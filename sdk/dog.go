// Package dog 是轻量版 APM（对齐大众点评 cat-go 使用手感）的纯 Go SDK 门面。
//
// 底层基于 OpenTelemetry Go SDK 内核，通过 OTLP/HTTP（protobuf）上报到 dog server，
// 跨进程传播使用 W3C traceparent。上下文传播全部显式经过 context.Context：
//
//	ctx, tx := dog.StartTransaction(ctx, "URL", "/api/order")
//	defer tx.Complete()
//	dog.LogEvent(ctx, "Cache", "hit", "key", "k1")
//	dog.LogError(ctx, "下单失败", err)
//
// 服务不可达时上报数据自动落盘（容量/天数上限），恢复后由后台任务补传。
package dog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alomerry/dog/sdk/internal/buffer"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// 以下属性键为 dog SDK 与 dog server 之间的约定，server 依赖它们做
// Transaction 归类与 Event 归类，修改需同步 server 端 ingest 逻辑。
const (
	// AttrTransactionType 标记 Transaction 的 type（如 URL / Cache / RPC）。
	AttrTransactionType = "dog.transaction.type"
	// AttrEventType 标记 Event 的 type（如 Error / Cache）。
	AttrEventType = "dog.event.type"
	// AttrTxnStatus 保存 SetStatus 写入的原始状态串。
	AttrTxnStatus = "dog.txn.status"
	// AttrStandaloneEvent 标记“无活跃 Transaction 时独立成 span 的事件”。
	AttrStandaloneEvent = "dog.standalone.event"
	// AttrDataPrefix 作为 AddData / LogEvent 附加数据的键前缀。
	AttrDataPrefix = "dog.data."
)

// StatusSuccess 与 cat-go 语义对齐的成功状态串；SetStatus 传入 "0" 或
// StatusSuccess 表示成功，其他值视为错误并记入报错大盘。
const StatusSuccess = "0"

type client struct {
	cfg         *config
	tracer      trace.Tracer
	meter       metric.Meter
	tp          *sdktrace.TracerProvider
	mp          *sdkmetric.MeterProvider
	buf         *buffer.Buffer
	flushCancel context.CancelFunc
	flushDone   chan struct{}
}

var (
	global atomic.Pointer[client]
	// initMu 串行化 Init：check-then-act 原子化（P1-3）。
	initMu sync.Mutex
)

// ErrAlreadyInitialized 表示重复调用 Init。
var ErrAlreadyInitialized = errors.New("dog: already initialized")

// Init 初始化全局 SDK：创建 TracerProvider / MeterProvider、OTLP/HTTP exporter
// 与本地文件缓冲。未调用 Init 时所有门面 API 均为安全 no-op。
// 并发安全：全程持锁，后到者返回 ErrAlreadyInitialized；
// metric 阶段中途失败时回收已建的 TracerProvider（内含 trace exporter），
// 更早阶段失败无长生命周期组件可泄漏（P3-6）。
func Init(opts ...Option) error {
	initMu.Lock()
	defer initMu.Unlock()
	if global.Load() != nil {
		return ErrAlreadyInitialized
	}
	cfg := &config{}
	for _, o := range opts {
		o(cfg)
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	cfg = cfg.withDefaults()

	bufDir := cfg.bufferDir
	if bufDir == "" {
		bufDir = defaultBufferDir()
	}
	buf, err := buffer.New(bufDir, buffer.Options{
		MaxBytes:      cfg.bufferMaxBytes,
		MaxAge:        cfg.bufferMaxAge,
		FlushInterval: 30 * time.Second,
	})
	if err != nil {
		return err
	}

	// 带缓冲的 HTTP 传输：上报失败落盘并向 exporter 返回合成 200，
	// 由缓冲器全权负责重试，避免 exporter 内部重试造成重复数据。
	plainClient := &http.Client{Timeout: 15 * time.Second}
	bufferedClient := &http.Client{
		Timeout:   15 * time.Second,
		Transport: &bufferedTransport{base: http.DefaultTransport, buf: buf},
	}

	res, err := resource.New(context.Background(),
		resource.WithAttributes(
			semconv.ServiceName(cfg.appName),
			semconv.ServiceVersion(cfg.version),
			attribute.String("deployment.environment.name", cfg.env),
			semconv.HostName(cfg.host),
		),
	)
	if err != nil {
		return fmt.Errorf("dog: build resource: %w", err)
	}

	traceOpts, err := traceEndpointOptions(cfg)
	if err != nil {
		return err
	}
	traceOpts = append(traceOpts, otlptracehttp.WithHTTPClient(bufferedClient))
	traceExp, err := otlptracehttp.New(context.Background(), traceOpts...)
	if err != nil {
		return fmt.Errorf("dog: create trace exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithBatcher(traceExp),
	)

	// metric 阶段失败时回收已建的 TracerProvider（内含 trace exporter），
	// 防止半初始化组件泄漏（P3-6）。更早阶段（resource 构建与 trace
	// exporter 创建）失败时无长生命周期组件可回收；flush goroutine
	// 在 global.Store 之后才启动，错误路径无需停启。
	cleanup := func(err error) error {
		cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer ccancel()
		_ = tp.Shutdown(cctx)
		return err
	}

	// metrics 采用 delta 时间语义：每次上报只含增量，
	// server 端可直接按分钟聚合，无需在服务端累计差值。
	metricOpts, err := metricEndpointOptions(cfg)
	if err != nil {
		return cleanup(err)
	}
	metricOpts = append(metricOpts,
		otlpmetrichttp.WithHTTPClient(bufferedClient),
		otlpmetrichttp.WithTemporalitySelector(deltaTemporality),
	)
	metricExp, err := otlpmetrichttp.New(context.Background(), metricOpts...)
	if err != nil {
		return cleanup(fmt.Errorf("dog: create metric exporter: %w", err))
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp,
			sdkmetric.WithInterval(cfg.reportInterval),
		)),
	)

	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	c := &client{
		cfg:       cfg,
		tracer:    tp.Tracer("github.com/alomerry/dog/sdk"),
		meter:     mp.Meter("github.com/alomerry/dog/sdk"),
		tp:        tp,
		mp:        mp,
		buf:       buf,
		flushDone: make(chan struct{}),
	}
	flushCtx, cancel := context.WithCancel(context.Background())
	c.flushCancel = cancel
	global.Store(c)

	// 启动即先补传一轮历史缓冲，再进入周期补传。
	go func() {
		defer close(c.flushDone)
		_ = buf.Flush(flushCtx, cfg.otlpTracePath(), plainClient)
		buf.Run(flushCtx, cfg.otlpTracePath(), plainClient)
	}()
	slog.Info("dog sdk initialized", slog.String("app", cfg.appName), slog.String("endpoint", cfg.endpoint))
	return nil
}

// Shutdown 刷新并关闭全部 provider，停止缓冲补传，释放 SDK 资源。
// 优雅退出场景务必调用（可挂在 main 的 defer 上）。
func Shutdown(ctx context.Context) error {
	c := global.Swap(nil)
	if c == nil {
		return nil
	}
	if c.flushCancel != nil {
		c.flushCancel()
		<-c.flushDone
		// 退出前最后补传一轮缓冲，尽量清空落盘数据。
		fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer fcancel()
		_ = c.buf.Flush(fctx, c.cfg.otlpTracePath(), &http.Client{Timeout: 10 * time.Second})
	}
	var errs []error
	if err := c.mp.ForceFlush(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := c.tp.ForceFlush(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := c.mp.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := c.tp.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// current 返回当前全局 client；未初始化时返回 nil。
func current() *client { return global.Load() }

func (c *config) otlpTracePath() string {
	base := strings.TrimSuffix(c.endpoint, "/")
	return base + "/v1/traces"
}
