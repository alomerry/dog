package dog_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	sdk "github.com/alomerry/dog/sdk"
	"github.com/alomerry/dog/sdk/internal/otlptest"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func setupSDK(t *testing.T) *otlptest.Collector {
	t.Helper()
	c := otlptest.New()
	t.Cleanup(c.Srv.Close)
	if err := sdk.Init(
		sdk.WithAppName("test-app"),
		sdk.WithEndpoint(c.Srv.URL),
		sdk.WithBufferDir(t.TempDir()),
		sdk.WithReportInterval(50*time.Millisecond),
	); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		_ = sdk.Shutdown(context.Background())
	})
	return c
}

func TestFacadeE2E(t *testing.T) {
	c := setupSDK(t)

	ctx, tx := sdk.StartTransaction(context.Background(), "URL", "/api/order")
	tx.AddData("orderNo", "123")
	sdk.LogEvent(ctx, "Cache", "hit", "key", "k1")

	_, child := sdk.StartTransaction(ctx, "RPC", "user-service")
	child.SetStatus("TIMEOUT")
	child.Complete()

	sdk.LogEvent(ctx, "Cache", "miss")
	tx.Complete()

	// 无活跃事务的事件/错误：独立标记 span。
	sdk.LogEvent(context.Background(), "App", "startup")
	sdk.LogError(context.Background(), "下单失败", errors.New("boom"))

	sdk.LogMetricForCount(context.Background(), "demo.count")
	sdk.LogMetricForDuration(context.Background(), "demo.cost", 50*time.Millisecond)
	sdk.LogMetricForSum(context.Background(), "demo.amount", 3.14)

	if err := sdk.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	spans := c.Spans()
	if len(spans) == 0 {
		t.Fatal("no spans exported")
	}

	root := findByName(spans, "/api/order")
	if root == nil {
		t.Fatal("root transaction not exported")
	}
	if root.TxnType != "URL" {
		t.Errorf("root txn type = %q, want URL", root.TxnType)
	}
	if root.App != "test-app" {
		t.Errorf("app = %q, want test-app", root.App)
	}
	if !hasEvent(root.Events, "hit") {
		t.Error("event 'hit' not recorded on root span")
	}

	childSpan := findByName(spans, "user-service")
	if childSpan == nil {
		t.Fatal("child transaction not exported")
	}
	if childSpan.Status != 2 {
		t.Errorf("child status = %d, want 2 (ERROR)", childSpan.Status)
	}
	if childSpan.TraceID != root.TraceID {
		t.Error("child span not in same trace")
	}

	standaloneErr := findByName(spans, "error")
	if standaloneErr == nil {
		t.Fatal("standalone error span not exported")
	}
	if !hasEvent(standaloneErr.Events, "error") {
		t.Error("standalone error span missing 'error' event")
	}

	if c.MetricCount("demo.count") == 0 {
		t.Error("metric demo.count not exported")
	}
	if c.MetricCount("demo.cost") == 0 {
		t.Error("metric demo.cost not exported")
	}
	if c.MetricCount("demo.amount") == 0 {
		t.Error("metric demo.amount not exported")
	}
}

func TestTransactionDurationOverride(t *testing.T) {
	c := setupSDK(t)
	_, tx := sdk.StartTransaction(context.Background(), "Task", "async-job")
	tx.SetDuration(500 * time.Millisecond)
	tx.Complete()
	if err := sdk.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	s := c.FindSpan("async-job")
	if s == nil {
		t.Fatal("span not exported")
	}
}

func TestNoopWhenNotInitialized(t *testing.T) {
	// 保证 Init 未调用时业务代码安全可用。
	ctx, tx := sdk.StartTransaction(context.Background(), "URL", "/noop")
	tx.AddData("k", "v")
	tx.SetStatus("ERR")
	tx.SetDuration(time.Second)
	tx.Complete()
	sdk.LogEvent(ctx, "T", "E")
	sdk.LogError(ctx, "msg", errors.New("x"))
	sdk.LogMetricForCount(ctx, "m")
	sdk.LogMetricForDuration(ctx, "m", time.Second)
	sdk.LogMetricForSum(ctx, "m", 1)
	if err := sdk.Shutdown(context.Background()); err != nil {
		t.Errorf("shutdown noop = %v", err)
	}
}

func TestInitRequiresAppName(t *testing.T) {
	if err := sdk.Init(sdk.WithEndpoint("http://127.0.0.1:1")); err == nil {
		t.Fatal("expected error without app name")
	}
}

func findByName(spans []*otlptest.SpanMeta, name string) *otlptest.SpanMeta {
	for _, s := range spans {
		if s.Name == name {
			return s
		}
	}
	return nil
}

func hasEvent(events []*tracepb.Span_Event, name string) bool {
	for _, e := range events {
		if e.GetName() == name {
			return true
		}
	}
	return false
}

// TestConcurrentInit 并发 Init：恰有一个胜者，其余返回
// ErrAlreadyInitialized；胜者可正常 Shutdown，无组件泄漏（P1-3）。
func TestConcurrentInit(t *testing.T) {
	c := otlptest.New()
	t.Cleanup(c.Srv.Close)

	const n = 8
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = sdk.Init(
				sdk.WithAppName("race-app"),
				sdk.WithEndpoint(c.Srv.URL),
				sdk.WithBufferDir(t.TempDir()),
				sdk.WithReportInterval(50*time.Millisecond),
			)
		}(i)
	}
	wg.Wait()

	winners, losers := 0, 0
	for _, err := range errs {
		switch {
		case err == nil:
			winners++
		case errors.Is(err, sdk.ErrAlreadyInitialized):
			losers++
		default:
			t.Fatalf("unexpected init error: %v", err)
		}
	}
	if winners != 1 || losers != n-1 {
		t.Fatalf("winners=%d losers=%d, want 1/%d", winners, losers, n-1)
	}
	// 胜者可完整 Shutdown：验证全局状态一致、provider 可释放。
	if err := sdk.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}
