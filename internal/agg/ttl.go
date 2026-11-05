package agg

import (
	"context"
	"log/slog"
	"time"

	"github.com/alomerry/dog/internal/store"
)

// TTLWorker 周期清理过期原始数据（spans/span_events/metrics）。
// 聚合报表长期保留。
type TTLWorker struct {
	st  store.MaintenanceStore
	ttl time.Duration
	log *slog.Logger
}

// NewTTLWorker 创建 TTL 清理 worker。
func NewTTLWorker(st store.MaintenanceStore, ttl time.Duration, log *slog.Logger) *TTLWorker {
	if log == nil {
		log = slog.Default()
	}
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &TTLWorker{st: st, ttl: ttl, log: log}
}

// Run 阻塞运行清理循环，ctx 取消后退出。
func (w *TTLWorker) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.RunOnce(ctx); err != nil {
				w.log.Error("ttl cleanup failed", slog.Any("err", err))
			}
		}
	}
}

// RunOnce 执行一轮清理（单测/启动时同步触发）。
func (w *TTLWorker) RunOnce(ctx context.Context) error {
	cutoff := time.Now().Add(-w.ttl).UnixMicro()
	deleted, err := w.st.DeleteRawBefore(ctx, cutoff)
	if err != nil {
		return err
	}
	if deleted > 0 {
		w.log.Info("ttl cleanup", slog.Int64("deleted", deleted), slog.Int64("cutoffUs", cutoff))
	}
	return nil
}
