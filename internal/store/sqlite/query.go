package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store"
)

// ListApps 返回出现过的应用名。
// 数据源取小时报表（长期保留、行数比原始表小两个数量级）+ metrics，
// 避免仪表盘每次加载全量扫描原始表（P2-4）。
func (s *sqliteStore) ListApps(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT DISTINCT app_name FROM txn_report_hour
UNION
SELECT DISTINCT app_name FROM error_report_hour
UNION
SELECT DISTINCT app_name FROM metrics`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list apps: %w", err)
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var app string
		if err := rows.Scan(&app); err != nil {
			return nil, fmt.Errorf("sqlite: scan app: %w", err)
		}
		out = append(out, app)
	}
	return out, rows.Err()
}

// ListTxnNames 返回 app 下出现过的 (type, name) 组合（仅填充 Type/Name/App）。
// 数据源取小时报表：与 Transaction 报表同源（standalone 事件行已被聚合排除），
// 且行数小、长期保留，避免全表扫描原始 spans（P2-4）。
func (s *sqliteStore) ListTxnNames(ctx context.Context, app string) ([]model.TxnReportRow, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT DISTINCT app_name, txn_type, name FROM txn_report_hour WHERE app_name = ?
ORDER BY txn_type, name`, app)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list txn names: %w", err)
	}
	defer rows.Close()
	out := make([]model.TxnReportRow, 0)
	for rows.Next() {
		var r model.TxnReportRow
		if err := rows.Scan(&r.AppName, &r.TxnType, &r.Name); err != nil {
			return nil, fmt.Errorf("sqlite: scan txn names: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// TxnReport 按条件查询 Transaction 报表（分钟/小时），返回结果含 Avg/P95/P99。
func (s *sqliteStore) TxnReport(ctx context.Context, q model.ReportQuery) ([]model.TxnReportRow, error) {
	g := store.Granularity(q.Granularity)
	if g == "" {
		g = store.GranularityMin
	}
	table, err := reportTable(g, "txn")
	if err != nil {
		return nil, err
	}
	where, args := reportFilter("ts", q, "txn_type", g)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT ts, app_name, txn_type, name, count, error_count, sum_us, min_us, max_us, buckets
FROM %s WHERE %s ORDER BY ts, app_name, txn_type, name`, table, where), args...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: query txn report: %w", err)
	}
	defer rows.Close()
	out, err := scanTxnReportRows(rows)
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].FillStats()
	}
	return out, nil
}

// ErrorReport 按条件查询报错大盘。
func (s *sqliteStore) ErrorReport(ctx context.Context, q model.ReportQuery) ([]model.ErrorReportRow, error) {
	g := store.Granularity(q.Granularity)
	if g == "" {
		g = store.GranularityMin
	}
	table, err := reportTable(g, "error")
	if err != nil {
		return nil, err
	}
	where, args := reportFilter("ts", q, "type", g)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT ts, app_name, category, type, name, count, sample
FROM %s WHERE %s ORDER BY ts, app_name, category, type, name`, table, where), args...)

	if err != nil {
		return nil, fmt.Errorf("sqlite: query error report: %w", err)
	}
	defer rows.Close()
	out := make([]model.ErrorReportRow, 0)
	for rows.Next() {
		var r model.ErrorReportRow
		if err := rows.Scan(&r.TS, &r.AppName, &r.Category, &r.Type, &r.Name, &r.Count, &r.Sample); err != nil {
			return nil, fmt.Errorf("sqlite: scan error report: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// reportFilter 组装报表查询条件。报表表 ts 列单位为 Unix 秒，
// 查询入参为 Unix 微秒，此处做一次换算（floor 到秒）。
// hour 粒度下 from 再 floor 到整点：小时桶 ts 为整点，from 落在小时中间时
// 必须包含该小时桶（否则默认 from=now-1h 在整点前几分钟会丢上一小时行）。
// typeCol 区分两张报表的 type 列名：txn_report 为 txn_type，error_report 为 type。
func reportFilter(tsCol string, q model.ReportQuery, typeCol string, g store.Granularity) (string, []any) {
	fromSec := q.FromUS / 1_000_000
	if g == store.GranularityHour {
		fromSec -= fromSec % 3600
	}
	where := tsCol + " >= ? AND " + tsCol + " < ?"
	args := []any{fromSec, q.ToUS / 1_000_000}
	if q.App != "" {
		where += " AND app_name = ?"
		args = append(args, q.App)
	}
	if q.Type != "" {
		where += " AND " + typeCol + " = ?"
		args = append(args, q.Type)
	}
	if q.Name != "" {
		where += " AND name = ?"
		args = append(args, q.Name)
	}
	return where, args
}

// Trace 返回 traceId 对应全部 span（事件已挂载），按 start 时间升序。
func (s *sqliteStore) Trace(ctx context.Context, traceID string) ([]model.Span, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT trace_id, span_id, parent_span_id, app_name, env, host, kind, name, txn_type,
	status, status_msg, start_us, end_us, duration_us, attrs
FROM spans WHERE trace_id = ? ORDER BY start_us ASC`, traceID)
	if err != nil {
		return nil, fmt.Errorf("sqlite: trace query: %w", err)
	}
	defer rows.Close()
	out := make([]model.Span, 0)
	spanIndex := map[string]int{} // span_id -> 下标
	for rows.Next() {
		var sp model.Span
		if err := rows.Scan(&sp.TraceID, &sp.SpanID, &sp.ParentSpanID, &sp.AppName, &sp.Env,
			&sp.Host, &sp.Kind, &sp.Name, &sp.TxnType, &sp.Status, &sp.StatusMsg,
			&sp.StartUS, &sp.EndUS, &sp.DurationUS, &sp.Attrs); err != nil {
			return nil, fmt.Errorf("sqlite: scan span: %w", err)
		}
		spanIndex[sp.SpanID] = len(out)
		out = append(out, sp)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	events, err := s.listSpanEvents(ctx, traceID)
	if err != nil {
		return nil, err
	}
	for _, ev := range events {
		if idx, ok := spanIndex[ev.SpanID]; ok {
			out[idx].Events = append(out[idx].Events, ev)
		}
	}
	return out, nil
}

// listSpanEvents 查询 trace 的全部事件（按时间升序，ts_us 微秒）。
func (s *sqliteStore) listSpanEvents(ctx context.Context, traceID string) ([]model.SpanEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT trace_id, span_id, app_name, ts_us, name, event_type, attrs
FROM span_events WHERE trace_id = ? ORDER BY ts_us ASC`, traceID)
	if err != nil {
		return nil, fmt.Errorf("sqlite: trace events query: %w", err)
	}
	defer rows.Close()
	out := make([]model.SpanEvent, 0)
	for rows.Next() {
		var ev model.SpanEvent
		if err := rows.Scan(&ev.TraceID, &ev.SpanID, &ev.AppName, &ev.TSUS, &ev.Name, &ev.EventType, &ev.Attrs); err != nil {
			return nil, fmt.Errorf("sqlite: scan event: %w", err)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// ListEvents 按条件查询事件（LogEvent / LogError），按时间倒序返回
// 至多 Limit 条（非空结果保证，空结果返回空切片）。
func (s *sqliteStore) ListEvents(ctx context.Context, q model.EventQuery) ([]model.SpanEvent, error) {
	where := "ts_us >= ? AND ts_us < ?"
	args := []any{q.FromUS, q.ToUS}
	if q.App != "" {
		where += " AND app_name = ?"
		args = append(args, q.App)
	}
	if q.Type != "" {
		where += " AND event_type = ?"
		args = append(args, q.Type)
	}
	if q.Name != "" {
		where += " AND name = ?"
		args = append(args, q.Name)
	}
	limit := q.Limit
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT trace_id, span_id, app_name, ts_us, name, event_type, attrs
FROM span_events WHERE %s ORDER BY ts_us DESC LIMIT %d`, where, limit), args...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list events: %w", err)
	}
	defer rows.Close()
	out := make([]model.SpanEvent, 0)
	for rows.Next() {
		var ev model.SpanEvent
		if err := rows.Scan(&ev.TraceID, &ev.SpanID, &ev.AppName, &ev.TSUS, &ev.Name, &ev.EventType, &ev.Attrs); err != nil {
			return nil, fmt.Errorf("sqlite: scan event: %w", err)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// metricPointsLimit 是原始指标点单次返回上限（防无鉴权内存放大，P2-7）。
const metricPointsLimit = 5000

// ListMetrics 返回原始 metric 数据点（按时间升序，至多 5000 条）。
func (s *sqliteStore) ListMetrics(ctx context.Context, q model.MetricQuery) ([]model.MetricPoint, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT app_name, name, kind, ts_us, value, count, sum, min, max, attrs
FROM metrics WHERE app_name = ? AND name = ? AND ts_us >= ? AND ts_us < ?
ORDER BY ts_us ASC LIMIT %d`, metricPointsLimit), q.App, q.Name, q.FromUS, q.ToUS)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list metrics: %w", err)
	}
	defer rows.Close()
	return scanMetricPoints(rows)
}

func scanMetricPoints(rows *sql.Rows) ([]model.MetricPoint, error) {
	out := make([]model.MetricPoint, 0)
	for rows.Next() {
		var p model.MetricPoint
		var value, sum, min, max sql.NullFloat64
		var count sql.NullInt64
		if err := rows.Scan(&p.AppName, &p.Name, &p.Kind, &p.TSUS, &value, &count, &sum, &min, &max, &p.Attrs); err != nil {
			return nil, fmt.Errorf("sqlite: scan metric: %w", err)
		}
		p.Value, p.HasValue = value.Float64, value.Valid
		p.Count, p.HasCount = count.Int64, count.Valid
		p.Sum = sum.Float64
		p.Min, p.HasMin = min.Float64, min.Valid
		p.Max, p.HasMax = max.Float64, max.Valid
		out = append(out, p)
	}
	return out, rows.Err()
}

// MetricRollup 按分钟聚合指标（count/sum/avg/min/max），兼容各类 kind：
// gauge/sum 行按 1 个点计 count；histogram 行直接使用 count/sum/min/max。
func (s *sqliteStore) MetricRollup(ctx context.Context, q model.MetricQuery) ([]model.MetricRollupRow, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT (ts_us/60000000)*60 AS minute,
	? AS app_name, ? AS name,
	COALESCE(MAX(kind), 'sum') AS kind,
	SUM(CASE WHEN count IS NULL THEN 1 ELSE count END),
	SUM(COALESCE(sum, COALESCE(value, 0))),
	MIN(COALESCE(min, value)),
	MAX(COALESCE(max, value))
FROM metrics
WHERE app_name = ? AND name = ? AND ts_us >= ? AND ts_us < ?
GROUP BY minute ORDER BY minute ASC`, q.App, q.Name, q.App, q.Name, q.FromUS, q.ToUS)
	if err != nil {
		return nil, fmt.Errorf("sqlite: metric rollup: %w", err)
	}
	defer rows.Close()
	out := make([]model.MetricRollupRow, 0)
	for rows.Next() {
		var r model.MetricRollupRow
		var min, max sql.NullFloat64
		if err := rows.Scan(&r.TS, &r.App, &r.Name, &r.Kind, &r.Count, &r.Sum, &min, &max); err != nil {
			return nil, fmt.Errorf("sqlite: scan metric rollup: %w", err)
		}
		if r.Count > 0 {
			r.Avg = r.Sum / r.Count
		}
		r.Min, r.Max = min.Float64, max.Float64
		out = append(out, r)
	}
	return out, rows.Err()
}
