// dog server 入口：单体单进程，包含 OTLP 接收、分钟级聚合、TTL 清理
// 与查询 API。配置由环境变量驱动（见 internal/config）。
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alomerry/dog/internal/config"
	"github.com/alomerry/dog/internal/server"
	"github.com/alomerry/dog/internal/store/sqlite"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.FromEnv()
	log.Info("dog starting", slog.String("config", cfg.String()))

	st, err := sqlite.Open(sqlite.Options{DBPath: cfg.DBPath})
	if err != nil {
		log.Error("open store failed", slog.Any("err", err))
		os.Exit(1)
	}

	rootCtx, cancel := context.WithCancel(context.Background())
	workers := server.NewWorkers(st, cfg, log)
	workers.Start(rootCtx, cfg, log)

	handler := server.NewHandler(st, log)
	srv := server.NewServer(handler, cfg.Addr)

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Info("signal received, shutting down", slog.String("signal", sig.String()))
	case err := <-errCh:
		log.Error("http server exited", slog.Any("err", err))
		st.Close()
		os.Exit(1)
	}

	// 优雅退出：HTTP 停接收与最终聚合使用独立超时预算，互不挤占（P3-5）。
	httpCtx, httpCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer httpCancel()
	if err := srv.Shutdown(httpCtx); err != nil {
		log.Warn("http shutdown", slog.Any("err", err))
	}
	cancel() // 停后台 worker 循环
	aggCtx, aggCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer aggCancel()
	workers.StopFinal(aggCtx) // 内部先等在途聚合退出（WaitGroup），再做最终聚合
	if err := st.Close(); err != nil {
		log.Warn("close store", slog.Any("err", err))
	}
	log.Info("dog stopped")
}
