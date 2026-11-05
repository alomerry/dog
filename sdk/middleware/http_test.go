package middleware_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdk "github.com/alomerry/dog/sdk"
	"github.com/alomerry/dog/sdk/internal/otlptest"
	"github.com/alomerry/dog/sdk/middleware"
	"go.opentelemetry.io/otel/propagation"
)

func setup(t *testing.T) *otlptest.Collector {
	t.Helper()
	c := otlptest.New()
	t.Cleanup(c.Srv.Close)
	if err := sdk.Init(
		sdk.WithAppName("mw-app"),
		sdk.WithEndpoint(c.Srv.URL),
		sdk.WithBufferDir(t.TempDir()),
		sdk.WithReportInterval(50*time.Millisecond),
	); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() { _ = sdk.Shutdown(context.Background()) })
	return c
}

func TestHTTPMiddleware(t *testing.T) {
	c := setup(t)
	mux := http.NewServeMux()
	mux.HandleFunc("/api/ok", func(w http.ResponseWriter, r *http.Request) {
		_, tx := sdk.StartTransaction(r.Context(), "RPC", "db-query")
		tx.Complete()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/api/fail", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	mux.HandleFunc("/api/panic", func(w http.ResponseWriter, r *http.Request) {
		panic("bad thing")
	})

	srv := httptest.NewServer(middleware.HTTP(mux))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL + "/api/ok")
	if err != nil {
		t.Fatalf("ok: %v", err)
	}
	resp.Body.Close()

	resp, err = srv.Client().Get(srv.URL + "/api/fail")
	if err != nil {
		t.Fatalf("fail: %v", err)
	}
	resp.Body.Close()

	resp, err = srv.Client().Get(srv.URL + "/api/panic")
	if err != nil {
		t.Fatalf("panic: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("panic response = %d, want 500", resp.StatusCode)
	}

	_ = sdk.Shutdown(context.Background())

	// 三个路由都未使用 ServeMux 内层 Pattern（中间件在 mux 外层），
	// 事务名应统一归一化为 GET /unmatched（P2-5），状态码区分各自语义。
	unmatched := 0
	errorStatus, okStatus := 0, 0
	for _, sp := range c.Spans() {
		if sp.Name != "GET /unmatched" || sp.TxnType != "URL" {
			continue
		}
		unmatched++
		if sp.Status == 2 {
			errorStatus++
		} else {
			okStatus++
		}
	}
	if unmatched != 3 {
		t.Errorf("unmatched spans = %d, want 3", unmatched)
	}
	if errorStatus != 2 || okStatus != 1 {
		t.Errorf("status split = (%d error, %d ok), want (2 error, 1 ok)", errorStatus, okStatus)
	}
	if c.FindSpan("db-query") == nil {
		t.Error("nested child transaction missing")
	}
}

func TestHTTPMiddlewareTraceparentPropagation(t *testing.T) {
	c := setup(t)
	srv := httptest.NewServer(middleware.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})))
	defer srv.Close()

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/propagate", nil)
	carrier := propagation.HeaderCarrier{}
	carrier.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	propagation.TraceContext{}.Inject(context.Background(), carrier)
	for k, vs := range carrier {
		for _, v := range vs {
			req.Header.Set(k, v)
		}
	}

	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	resp.Body.Close()

	_ = sdk.Shutdown(context.Background())
	s := c.FindSpan("GET /unmatched")
	if s == nil {
		t.Fatal("span missing")
	}
	if !strings.EqualFold(s.TraceID, traceID) {
		t.Errorf("trace id = %s, want %s (traceparent not propagated)", s.TraceID, traceID)
	}
}
