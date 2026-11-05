// Package server 组装 dog server 的 HTTP 路由与后台任务：
//
//	/v1/traces /v1/metrics   OTLP/HTTP 接收（protobuf/JSON）
//	/api/v1/*                查询 REST API
//	/healthz                 健康检查
//	/openapi.yaml            OpenAPI 3.0 文档（内嵌）
package server

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/alomerry/dog/docs"
	"github.com/alomerry/dog/internal/agg"
	"github.com/alomerry/dog/internal/api"
	"github.com/alomerry/dog/internal/config"
	"github.com/alomerry/dog/internal/ingest"
	"github.com/alomerry/dog/internal/store"
)

// NewHandler 组装完整路由（带访问日志）。
func NewHandler(st store.Store, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	ingest.New(st, log).Register(mux)
	api.New(st, log).Register(mux)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write([]byte(docs.OpenAPI))
	})
	return logMiddleware(mux, log)
}

// Server 封装 http.Server。
type Server struct {
	http *http.Server
}

// NewServer 创建 HTTP server。
func NewServer(h http.Handler, addr string) *Server {
	return &Server{http: &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
	}}
}

// ListenAndServe 启动监听。
func (s *Server) ListenAndServe() error { return s.http.ListenAndServe() }

// Shutdown 优雅关闭（等待活跃连接退出）。
func (s *Server) Shutdown(ctx context.Context) error { return s.http.Shutdown(ctx) }

// Workers 封装后台任务（聚合 + TTL）。
type Workers struct {
	agg *agg.Worker
	ttl *agg.TTLWorker
}

// NewWorkers 创建后台任务组。
func NewWorkers(st store.Store, cfg config.Config, log *slog.Logger) *Workers {
	return &Workers{
		agg: agg.New(st, log),
		ttl: agg.NewTTLWorker(st, cfg.RawTTL, log),
	}
}

// Start 启动全部后台任务（ctx 取消即全部退出）。
func (w *Workers) Start(ctx context.Context, cfg config.Config, log *slog.Logger) {
	go w.agg.Run(ctx, cfg.AggInterval)
	go w.ttl.Run(ctx, cfg.TTLInterval)
	log.Info("background workers started",
		slog.Duration("aggInterval", cfg.AggInterval),
		slog.Duration("ttlInterval", cfg.TTLInterval),
		slog.Duration("rawTTL", cfg.RawTTL))
}

// StopFinal 退出前尽量把已完成分钟聚齐（最终一次 catch-up）。
func (w *Workers) StopFinal(ctx context.Context) {
	w.agg.CatchUp(ctx)
}

func logMiddleware(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: 200}
		next.ServeHTTP(rec, r)
		log.Info("http request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", rec.code),
			slog.Duration("duration", time.Since(start)))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// Flush 透传 http.Flusher。
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
