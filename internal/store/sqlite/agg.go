package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store"
)

// AggTxnRaw 在 SQL 内完成 [fromUS,toUS) 窗口的分组统计与分桶。
func (s *sqliteStore) AggTxnRaw(ctx context.Context, fromUS, toUS int64) ([]model.TxnRawRow, error) {
	// 动态生成耗时分桶表达式（与 model.BucketBoundsMS 保持一致）。
	var cases []string
	for i, ub := range model.BucketBoundsMS {
		ubUS := ub * 1000
		switch i {
		case 0:
			cases = append(cases, fmt.Sprintf("SUM(CASE WHEN duration_us < %d THEN 1 ELSE 0 END)", ubUS))
		default:
			lbUS := model.BucketBoundsMS[i-1] * 1000
			cases = append(cases, fmt.Sprintf(
				"SUM(CASE WHEN duration_us >= %d AND duration_us < %d THEN 1 ELSE 0 END)", lbUS, ubUS))
		}
	}
	lastLB := model.BucketBoundsMS[len(model.BucketBoundsMS)-1] * 1000
	cases = append(cases, fmt.Sprintf("SUM(CASE WHEN duration_us >= %d THEN 1 ELSE 0 END)", lastLB))

	query := fmt.Sprintf(`
SELECT app_name, txn_type, name, COUNT(*), SUM(status = 2), SUM(duration_us),
	MIN(duration_us), MAX(duration_us), %s
FROM spans
WHERE start_us >= ? AND start_us < ?
  AND attrs NOT LIKE '%%"dog.standalone.event":true%%'
GROUP BY app_name, txn_type, name`, strings.Join(cases, ", "))

	rows, err := s.db.QueryContext(ctx, query, fromUS, toUS)
	if err != nil {
		return nil, fmt.Errorf("sqlite: agg txn raw: %w", err)
	}
	defer rows.Close()

	scan := make([]any, 0, 9+model.BucketCount)
	var out []model.TxnRawRow
	for rows.Next() {
		row := model.TxnRawRow{Buckets: make([]int64, model.BucketCount)}
		scan = scan[:0]
		scan = append(scan, &row.AppName, &row.TxnType, &row.Name,
			&row.Count, &row.ErrorCount, &row.SumUS, &row.MinUS, &row.MaxUS)
		for i := range row.Buckets {
			scan = append(scan, &row.Buckets[i])
		}
		if err := rows.Scan(scan...); err != nil {
			return nil, fmt.Errorf("sqlite: scan agg txn raw: %w", err)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// AggErrorRaw 返回窗口内错误统计：error span（status=2）+ error 事件
// （event_type='Error'）。事件样本消息从 attrs JSON 中提取。
func (s *sqliteStore) AggErrorRaw(ctx context.Context, fromUS, toUS int64) ([]model.ErrorRawRow, error) {
	var out []model.ErrorRawRow

	spanRows, err := s.db.QueryContext(ctx, `
SELECT app_name, txn_type, name, COUNT(*), MIN(status_msg)
FROM spans
WHERE status = 2 AND start_us >= ? AND start_us < ?
GROUP BY app_name, txn_type, name`, fromUS, toUS)
	if err != nil {
		return nil, fmt.Errorf("sqlite: agg error spans: %w", err)
	}
	defer spanRows.Close()
	for spanRows.Next() {
		var r model.ErrorRawRow
		var msg sql.NullString
		if err := spanRows.Scan(&r.AppName, &r.Type, &r.Name, &r.Count, &msg); err != nil {
			return nil, fmt.Errorf("sqlite: scan error spans: %w", err)
		}
		r.Category = "span"
		r.Sample = truncate(msg.String, 512)
		out = append(out, r)
	}
	if err := spanRows.Err(); err != nil {
		return nil, err
	}

	eventRows, err := s.db.QueryContext(ctx, `
SELECT app_name, name, attrs FROM span_events
WHERE event_type = 'Error' AND ts_us >= ? AND ts_us < ?`, fromUS, toUS)
	if err != nil {
		return nil, fmt.Errorf("sqlite: agg error events: %w", err)
	}
	defer eventRows.Close()
	groups := map[string]*model.ErrorRawRow{}
	for eventRows.Next() {
		var app, name, attrs string
		if err := eventRows.Scan(&app, &name, &attrs); err != nil {
			return nil, fmt.Errorf("sqlite: scan error events: %w", err)
		}
		key := app + "\x00" + name
		g, ok := groups[key]
		if !ok {
			g = &model.ErrorRawRow{AppName: app, Category: "event", Type: "Error", Name: name}
			groups[key] = g
		}
		g.Count++
		if g.Sample == "" {
			g.Sample = truncate(eventMessage(attrs), 512)
		}
	}
	if err := eventRows.Err(); err != nil {
		return nil, err
	}
	for _, g := range groups {
		out = append(out, *g)
	}
	return out, nil
}

// eventMessage 从事件 attrs JSON 提取错误消息（SDK 约定键 dog.data.message）。
func eventMessage(attrsJSON string) string {
	if attrsJSON == "" {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(attrsJSON), &m); err != nil {
		return ""
	}
	if v, ok := m["dog.data.message"].(string); ok {
		return v
	}
	return ""
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// txnReportTable 返回粒度对应的报表表名。
func txnReportTable(g store.Granularity) (string, error) {
	switch g {
	case store.GranularityMin:
		return "txn_report_min", nil
	case store.GranularityHour:
		return "txn_report_hour", nil
	default:
		return "", fmt.Errorf("sqlite: unknown granularity %q", g)
	}
}

func errorReportTable(g store.Granularity) (string, error) {
	switch g {
	case store.GranularityMin:
		return "error_report_min", nil
	case store.GranularityHour:
		return "error_report_hour", nil
	default:
		return "", fmt.Errorf("sqlite: unknown granularity %q", g)
	}
}

// TxnReportRows 读取 [fromUS,toUS)（Unix 微秒）窗口内的报表行。
func (s *sqliteStore) TxnReportRows(ctx context.Context, g store.Granularity, fromUS, toUS int64) ([]model.TxnReportRow, error) {
	table, err := txnReportTable(g)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT ts, app_name, txn_type, name, count, error_count, sum_us, min_us, max_us, buckets
FROM %s WHERE ts >= ? AND ts < ?`, table), fromUS/1e6, toUS/1e6)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read txn report: %w", err)
	}
	defer rows.Close()
	return scanTxnReportRows(rows)
}

func scanTxnReportRows(rows *sql.Rows) ([]model.TxnReportRow, error) {
	var out []model.TxnReportRow
	for rows.Next() {
		var r model.TxnReportRow
		var bucketsJSON string
		if err := rows.Scan(&r.TS, &r.AppName, &r.TxnType, &r.Name, &r.Count, &r.ErrorCount,
			&r.SumUS, &r.MinUS, &r.MaxUS, &bucketsJSON); err != nil {
			return nil, fmt.Errorf("sqlite: scan txn report: %w", err)
		}
		if bucketsJSON != "" && bucketsJSON != "[]" {
			_ = json.Unmarshal([]byte(bucketsJSON), &r.Buckets)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertTxnReport 覆盖写报表行（ts 为 Unix 秒）。
func (s *sqliteStore) UpsertTxnReport(ctx context.Context, g store.Granularity, rows []model.TxnReportRow) error {
	table, err := txnReportTable(g)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin: %w", err)
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, fmt.Sprintf(`
INSERT INTO %s (ts, app_name, txn_type, name, count, error_count, sum_us, min_us, max_us, buckets)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(ts, app_name, txn_type, name) DO UPDATE SET
	count = excluded.count, error_count = excluded.error_count,
	sum_us = excluded.sum_us, min_us = excluded.min_us, max_us = excluded.max_us,
	buckets = excluded.buckets`, table))
	if err != nil {
		return fmt.Errorf("sqlite: prepare upsert txn report: %w", err)
	}
	defer stmt.Close()
	for _, r := range rows {
		bucketsJSON, err := json.Marshal(r.Buckets)
		if err != nil {
			return fmt.Errorf("sqlite: marshal buckets: %w", err)
		}
		if _, err := stmt.ExecContext(ctx, r.TS, r.AppName, r.TxnType, r.Name,
			r.Count, r.ErrorCount, r.SumUS, r.MinUS, r.MaxUS, string(bucketsJSON)); err != nil {
			return fmt.Errorf("sqlite: upsert txn report: %w", err)
		}
	}
	return tx.Commit()
}

// ErrorReportRows 读取 [fromUS,toUS) 窗口内的错误报表行。
func (s *sqliteStore) ErrorReportRows(ctx context.Context, g store.Granularity, fromUS, toUS int64) ([]model.ErrorReportRow, error) {
	table, err := errorReportTable(g)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT ts, app_name, category, type, name, count, sample
FROM %s WHERE ts >= ? AND ts < ?`, table), fromUS/1e6, toUS/1e6)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read error report: %w", err)
	}
	defer rows.Close()
	var out []model.ErrorReportRow
	for rows.Next() {
		var r model.ErrorReportRow
		if err := rows.Scan(&r.TS, &r.AppName, &r.Category, &r.Type, &r.Name, &r.Count, &r.Sample); err != nil {
			return nil, fmt.Errorf("sqlite: scan error report: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertErrorReport 覆盖写错误报表行。
func (s *sqliteStore) UpsertErrorReport(ctx context.Context, g store.Granularity, rows []model.ErrorReportRow) error {
	table, err := errorReportTable(g)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin: %w", err)
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, fmt.Sprintf(`
INSERT INTO %s (ts, app_name, category, type, name, count, sample)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(ts, app_name, category, type, name) DO UPDATE SET
	count = excluded.count, sample = excluded.sample`, table))
	if err != nil {
		return fmt.Errorf("sqlite: prepare upsert error report: %w", err)
	}
	defer stmt.Close()
	for _, r := range rows {
		if _, err := stmt.ExecContext(ctx, r.TS, r.AppName, r.Category, r.Type, r.Name, r.Count, r.Sample); err != nil {
			return fmt.Errorf("sqlite: upsert error report: %w", err)
		}
	}
	return tx.Commit()
}

// GetCursor 读取聚合游标。
func (s *sqliteStore) GetCursor(ctx context.Context, key string) (int64, bool, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM agg_state WHERE key = ?`, key).Scan(&v)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("sqlite: get cursor: %w", err)
	}
	var out int64
	if _, err := fmt.Sscanf(v, "%d", &out); err != nil {
		return 0, false, fmt.Errorf("sqlite: parse cursor %q: %w", v, err)
	}
	return out, true, nil
}

// SetCursor 写入聚合游标。
func (s *sqliteStore) SetCursor(ctx context.Context, key string, value int64) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO agg_state (key, value) VALUES (?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, fmt.Sprintf("%d", value))
	if err != nil {
		return fmt.Errorf("sqlite: set cursor: %w", err)
	}
	return nil
}
