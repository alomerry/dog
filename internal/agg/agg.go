// Package agg 实现分钟级预聚合 worker：
//
// 每个完成的分钟窗口（如 10:01:00~10:02:00 的数据在 >= 10:02:00 后可见）：
//  1. 扫描原始 spans 按 app/type/name 分组 → txn_report_min（count/error/
//     sum/min/max/耗时分布桶）
//  2. 扫描 error span（status=ERROR）与 error 事件 → error_report_min
//  3. 分钟结果增量合并进对应小时桶（txn_report_hour / error_report_hour）
//  4. 推进聚合游标（agg_state），崩溃重启后自动补齐未聚合分钟
//
// 分钟报表与小时桶、游标推进由 store.UpsertAggMinute 在单个存储事务内
// 原子提交：分钟行按原始数据整窗口重算覆盖（非累加合并），同一窗口重放
// （崩溃恢复/重跑）结果幂等。原始数据由 TTL 清理，分钟报表有独立 TTL，
// 小时报表长期保留。
package agg

import (
	"context"
	"log/slog"
	"time"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store"
)

const minuteCursorKey = "agg_minute_cursor"

const minuteSec = 60

// Worker 周期执行分钟级聚合。
type Worker struct {
	st  store.AggStore
	log *slog.Logger
	// InitialLookback 是全新库（无游标）时向前回溯的聚合窗口，
	// 覆盖"服务停机期间 SDK 本地缓冲、恢复后补传"的历史数据场景。
	InitialLookback time.Duration
}

// New 创建聚合 worker，默认初始回溯窗口 6h。
func New(st store.AggStore, log *slog.Logger) *Worker {
	if log == nil {
		log = slog.Default()
	}
	return &Worker{st: st, log: log, InitialLookback: 6 * time.Hour}
}

// Run 阻塞运行聚合循环（先补齐历史，再按周期触发），ctx 取消后退出。
func (w *Worker) Run(ctx context.Context, interval time.Duration) {
	w.CatchUp(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.CatchUp(ctx)
		}
	}
}

// CatchUp 把所有已完成的分钟窗口聚合到最新（也用于单测同步触发）。
func (w *Worker) CatchUp(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		aggregated, err := w.tick(ctx)
		if err != nil {
			w.log.Error("aggregate minute failed", slog.Any("err", err))
			return
		}
		if !aggregated {
			return
		}
	}
}

func (w *Worker) tick(ctx context.Context) (bool, error) {
	now := time.Now().Unix()
	cursor, ok, err := w.st.GetCursor(ctx, minuteCursorKey)
	if err != nil {
		return false, err
	}
	if !ok {
		// 全新库：回溯 InitialLookback，覆盖停机期间缓冲补传的数据；
		// 空窗口聚合开销极低（库与数据同生命周期，无重复计数问题）。
		if w.InitialLookback > 0 {
			cursor = alignMinute(now) - int64(w.InitialLookback/time.Minute)*minuteSec
		} else {
			cursor = alignMinute(now)
		}
	}
	next := cursor + minuteSec
	// 分钟 next 完成的条件：now >= next + 60s。
	if next+minuteSec > now {
		return false, nil
	}
	if err := w.AggregateMinute(ctx, next); err != nil {
		return false, err
	}
	return true, nil
}

// AggregateMinute 聚合单个分钟窗口（起始秒必须是分钟对齐）：
// 在 SQL 内完成分组/分桶后，分钟报表、小时桶重算与游标推进由
// store.UpsertAggMinute 单事务原子提交。
func (w *Worker) AggregateMinute(ctx context.Context, minute int64) error {
	fromUS, toUS := minute*1_000_000, (minute+minuteSec)*1_000_000

	raw, err := w.st.AggTxnRaw(ctx, fromUS, toUS)
	if err != nil {
		return err
	}
	txnMin := make([]model.TxnReportRow, 0, len(raw))
	for _, r := range raw {
		txnMin = append(txnMin, model.TxnReportRow{
			TS:         minute,
			AppName:    r.AppName,
			TxnType:    r.TxnType,
			Name:       r.Name,
			Count:      r.Count,
			ErrorCount: r.ErrorCount,
			SumUS:      r.SumUS,
			MinUS:      r.MinUS,
			MaxUS:      r.MaxUS,
			Buckets:    r.Buckets,
		})
	}

	errRaw, err := w.st.AggErrorRaw(ctx, fromUS, toUS)
	if err != nil {
		return err
	}
	errMin := make([]model.ErrorReportRow, 0, len(errRaw))
	for _, r := range errRaw {
		errMin = append(errMin, model.ErrorReportRow{
			TS:       minute,
			AppName:  r.AppName,
			Category: r.Category,
			Type:     r.Type,
			Name:     r.Name,
			Count:    r.Count,
			Sample:   r.Sample,
		})
	}

	return w.st.UpsertAggMinute(ctx, store.AggMinuteBatch{
		CursorKey: minuteCursorKey,
		Minute:    minute,
		TxnMin:    txnMin,
		ErrMin:    errMin,
	})
}

func alignMinute(sec int64) int64 { return sec - sec%minuteSec }
