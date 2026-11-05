package agg

import (
	"context"
	"log/slog"
	"time"

	"github.com/alomerry/dog/internal/store"
)

// TTLWorker 周期清理过期数据：
//   - 原始数据（spans/span_events/metrics）：rawTTL，默认 7 天；
//   - 分钟粒度报表（*_report_min）：reportTTL，默认 90 天；
//   - 小时粒度报表：长期保留。
type TTLWorker struct {
	st        store.MaintenanceStore
	rawTTL    time.Duration
	reportTTL time.Duration
	log       *slog.Logger
}

// NewTTLWorker 创建 TTL 清理 worker（<=0 的 TTL 由 config 层兜底，这里再防御一次）。
func NewTTLWorker(st store.MaintenanceStore, rawTTL, reportTTL time.Duration, log *slog.Logger) *TTLWorker {
	if log == nil {
		log = slog.Default()
	}
	if rawTTL <= 0 {
		rawTTL = 7 * 24 * time.Hour
	}
	if reportTTL <= 0 {
		reportTTL = 90 * 24 * time.Hour
	}
	return &TTLWorker{st: st, rawTTL: rawTTL, reportTTL: reportTTL, log: log}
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
	rawCutoff := time.Now().Add(-w.rawTTL).UnixMicro()
	deleted, err := w.st.DeleteRawBefore(ctx, rawCutoff)
	if err != nil {
		return err
	}
	// 分钟报表保留策略（Unix 秒）；小时报表长期保留。
	reportCutoff := time.Now().Add(-w.reportTTL).Unix()
	deletedReport, err := w.st.DeleteReportMinBefore(ctx, reportCutoff)
	if err != nil {
		return err
	}
	if deleted > 0 || deletedReport > 0 {
		w.log.Info("ttl cleanup",
			slog.Int64("rawDeleted", deleted),
			slog.Int64("reportMinDeleted", deletedReport),
			slog.Int64("rawCutoffUs", rawCutoff),
			slog.Int64("reportCutoffSec", reportCutoff))
	}
	return nil
}
