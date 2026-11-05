// Package agg 实现分钟级预聚合 worker：
//
// 每个完成的分钟窗口（如 10:01:00~10:02:00 的数据在 >= 10:02:00 后可见）：
//  1. 扫描原始 spans 按 app/type/name 分组 → txn_report_min（count/error/
//     sum/min/max/耗时分布桶）
//  2. 扫描 error span（status=ERROR）与 error 事件 → error_report_min
//  3. 分钟结果增量合并进对应小时桶（txn_report_hour / error_report_hour）
//  4. 推进聚合游标（agg_state），崩溃重启后自动补齐未聚合分钟
//
// 报表长期保留；原始数据由 TTL 清理。写入采用“读旧值合并后覆盖写”，
// 同一分钟窗口只由单 worker 处理，天然无并发冲突。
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

// AggregateMinute 聚合单个分钟窗口（起始秒必须是分钟对齐）。
func (w *Worker) AggregateMinute(ctx context.Context, minute int64) error {
	fromUS, toUS := minute*1e6, (minute+minuteSec)*1e6

	// --- Transaction 报表（分钟） ---
	raw, err := w.st.AggTxnRaw(ctx, fromUS, toUS)
	if err != nil {
		return err
	}
	minuteRows := make([]model.TxnReportRow, 0, len(raw))
	for _, r := range raw {
		row := model.TxnReportRow{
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
		}
		row.FillStats()
		minuteRows = append(minuteRows, row)
	}
	if err := w.mergeWriteTxn(ctx, store.GranularityMin, minuteRows); err != nil {
		return err
	}

	// --- 小时桶增量合并 ---
	hour := minute - minute%3600
	hourRows := make([]model.TxnReportRow, len(minuteRows))
	copy(hourRows, minuteRows)
	for i := range hourRows {
		hourRows[i].TS = hour
	}
	if err := w.mergeWriteTxn(ctx, store.GranularityHour, hourRows); err != nil {
		return err
	}

	// --- 错误大盘（分钟 + 小时） ---
	errRaw, err := w.st.AggErrorRaw(ctx, fromUS, toUS)
	if err != nil {
		return err
	}
	errRows := make([]model.ErrorReportRow, 0, len(errRaw))
	for _, r := range errRaw {
		errRows = append(errRows, model.ErrorReportRow{
			TS:       minute,
			AppName:  r.AppName,
			Category: r.Category,
			Type:     r.Type,
			Name:     r.Name,
			Count:    r.Count,
			Sample:   r.Sample,
		})
	}
	if err := w.mergeWriteError(ctx, store.GranularityMin, errRows); err != nil {
		return err
	}
	for i := range errRows {
		errRows[i].TS = hour
	}
	if err := w.mergeWriteError(ctx, store.GranularityHour, errRows); err != nil {
		return err
	}

	return w.st.SetCursor(ctx, minuteCursorKey, minute)
}

func alignMinute(sec int64) int64 { return sec - sec%minuteSec }

// mergeWriteTxn 将新行与库中已有行合并后覆盖写入。
func (w *Worker) mergeWriteTxn(ctx context.Context, g store.Granularity, rows []model.TxnReportRow) error {
	if len(rows) == 0 {
		return nil
	}
	existing, err := w.st.TxnReportRows(ctx, g, rows[0].TS*1e6, (rows[0].TS+1)*1e6)
	if err != nil {
		return err
	}
	byKey := map[string]model.TxnReportRow{}
	for _, e := range existing {
		byKey[txnKey(e)] = e
	}
	for i := range rows {
		if base, ok := byKey[txnKey(rows[i])]; ok {
			rows[i] = mergeTxnRow(base, rows[i])
		}
	}
	return w.st.UpsertTxnReport(ctx, g, rows)
}

// mergeWriteError 将错误报表新行与已有行合并后覆盖写入。
func (w *Worker) mergeWriteError(ctx context.Context, g store.Granularity, rows []model.ErrorReportRow) error {
	if len(rows) == 0 {
		return nil
	}
	existing, err := w.st.ErrorReportRows(ctx, g, rows[0].TS*1e6, (rows[0].TS+1)*1e6)
	if err != nil {
		return err
	}
	byKey := map[string]model.ErrorReportRow{}
	for _, e := range existing {
		byKey[errorKey(e)] = e
	}
	for i := range rows {
		if base, ok := byKey[errorKey(rows[i])]; ok {
			rows[i].Count += base.Count
			if rows[i].Sample == "" {
				rows[i].Sample = base.Sample
			}
		}
	}
	return w.st.UpsertErrorReport(ctx, g, rows)
}

func txnKey(r model.TxnReportRow) string {
	return r.TxnType + "\x00" + r.Name + "\x00" + r.AppName
}

func errorKey(r model.ErrorReportRow) string {
	return r.Category + "\x00" + r.Type + "\x00" + r.Name + "\x00" + r.AppName
}

// mergeTxnRow 增量合并计数/耗时/分布桶。
func mergeTxnRow(base, inc model.TxnReportRow) model.TxnReportRow {
	out := base
	out.Count += inc.Count
	out.ErrorCount += inc.ErrorCount
	out.SumUS += inc.SumUS
	if inc.MinUS > 0 && (out.MinUS == 0 || inc.MinUS < out.MinUS) {
		out.MinUS = inc.MinUS
	}
	if inc.MaxUS > out.MaxUS {
		out.MaxUS = inc.MaxUS
	}
	out.Buckets = addBuckets(base.Buckets, inc.Buckets)
	out.FillStats()
	return out
}

func addBuckets(a, b []int64) []int64 {
	n := model.BucketCount
	out := make([]int64, n)
	for i := 0; i < n; i++ {
		if i < len(a) {
			out[i] += a[i]
		}
		if i < len(b) {
			out[i] += b[i]
		}
	}
	return out
}
