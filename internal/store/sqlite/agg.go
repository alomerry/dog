package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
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

// reportTable 返回粒度对应的报表表名（kind: "txn" | "error"）。
func reportTable(g store.Granularity, kind string) (string, error) {
	switch g {
	case store.GranularityMin:
		return kind + "_report_min", nil
	case store.GranularityHour:
		return kind + "_report_hour", nil
	default:
		return "", fmt.Errorf("sqlite: unknown granularity %q", g)
	}
}

func scanTxnReportRows(rows *sql.Rows) ([]model.TxnReportRow, error) {
	out := make([]model.TxnReportRow, 0)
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

// 报表表 upsert 语句：ON CONFLICT 全字段取 excluded.*（覆盖写而非累加），
// 配合"整窗口重算"保证同一分钟重放幂等。
const upsertTxnSQL = `
INSERT INTO %s (ts, app_name, txn_type, name, count, error_count, sum_us, min_us, max_us, buckets)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(ts, app_name, txn_type, name) DO UPDATE SET
	count = excluded.count, error_count = excluded.error_count,
	sum_us = excluded.sum_us, min_us = excluded.min_us, max_us = excluded.max_us,
	buckets = excluded.buckets`

const upsertErrorSQL = `
INSERT INTO %s (ts, app_name, category, type, name, count, sample)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(ts, app_name, category, type, name) DO UPDATE SET
	count = excluded.count, sample = excluded.sample`

// UpsertAggMinute 原子提交单个分钟窗口的聚合结果：
//  1. 分钟报表覆盖写（txn/error）；
//  2. 小时桶由该小时全部分钟行在同一事务内重算后覆盖写；
//  3. 聚合游标推进到 minute。
//
// 全部语句在同一事务提交，任一步失败整体回滚；同窗口重放结果幂等。
// 时间单位约定：minute/hour/游标为 Unix 秒；报表行内 sum_us/min_us/max_us
// 为微秒（原始表单位），ts 列为秒。
func (s *sqliteStore) UpsertAggMinute(ctx context.Context, b store.AggMinuteBatch) error {
	hour := b.Minute - b.Minute%3600
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin agg minute: %w", err)
	}
	defer tx.Rollback()

	if len(b.TxnMin) > 0 {
		if err := upsertTxnRows(ctx, tx, "txn_report_min", b.TxnMin); err != nil {
			return err
		}
		hourRows, err := recomputeTxnHour(ctx, tx, hour)
		if err != nil {
			return err
		}
		if err := upsertTxnRows(ctx, tx, "txn_report_hour", hourRows); err != nil {
			return err
		}
	}
	if len(b.ErrMin) > 0 {
		if err := upsertErrorRows(ctx, tx, "error_report_min", b.ErrMin); err != nil {
			return err
		}
		hourRows, err := recomputeErrorHour(ctx, tx, hour)
		if err != nil {
			return err
		}
		if err := upsertErrorRows(ctx, tx, "error_report_hour", hourRows); err != nil {
			return err
		}
	}
	// 游标与报表同事务：崩溃回滚后重放幂等（P1-1）。
	if _, err := tx.ExecContext(ctx, `
INSERT INTO agg_state (key, value) VALUES (?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		b.CursorKey, strconv.FormatInt(b.Minute, 10)); err != nil {
		return fmt.Errorf("sqlite: set agg cursor: %w", err)
	}
	return tx.Commit()
}

func upsertTxnRows(ctx context.Context, tx *sql.Tx, table string, rows []model.TxnReportRow) error {
	stmt, err := tx.PrepareContext(ctx, fmt.Sprintf(upsertTxnSQL, table))
	if err != nil {
		return fmt.Errorf("sqlite: prepare upsert %s: %w", table, err)
	}
	defer stmt.Close()
	for _, r := range rows {
		bucketsJSON, err := json.Marshal(r.Buckets)
		if err != nil {
			return fmt.Errorf("sqlite: marshal buckets: %w", err)
		}
		if _, err := stmt.ExecContext(ctx, r.TS, r.AppName, r.TxnType, r.Name,
			r.Count, r.ErrorCount, r.SumUS, r.MinUS, r.MaxUS, string(bucketsJSON)); err != nil {
			return fmt.Errorf("sqlite: upsert %s: %w", table, err)
		}
	}
	return nil
}

func upsertErrorRows(ctx context.Context, tx *sql.Tx, table string, rows []model.ErrorReportRow) error {
	stmt, err := tx.PrepareContext(ctx, fmt.Sprintf(upsertErrorSQL, table))
	if err != nil {
		return fmt.Errorf("sqlite: prepare upsert %s: %w", table, err)
	}
	defer stmt.Close()
	for _, r := range rows {
		if _, err := stmt.ExecContext(ctx, r.TS, r.AppName, r.Category, r.Type, r.Name, r.Count, r.Sample); err != nil {
			return fmt.Errorf("sqlite: upsert %s: %w", table, err)
		}
	}
	return nil
}

// recomputeTxnHour 读取该小时全部分钟行（含本事务刚写入的行），
// 合并重算出小时桶行（TS 统一为 hour）。替换旧"增量合并"语义，
// 保证重放不翻倍。
func recomputeTxnHour(ctx context.Context, tx *sql.Tx, hour int64) ([]model.TxnReportRow, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT ts, app_name, txn_type, name, count, error_count, sum_us, min_us, max_us, buckets
FROM txn_report_min WHERE ts >= ? AND ts < ? ORDER BY ts ASC`, hour, hour+3600)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read txn hour source: %w", err)
	}
	defer rows.Close()
	minuteRows, err := scanTxnReportRows(rows)
	if err != nil {
		return nil, err
	}
	// 注意：base 必须指向 minuteRows 底层元素——若追加值拷贝到 out，
	// 后续同 key 累加只写 map 指针本体，out 内元素不更新，
	// 跨分钟数据会静默丢失（R1 回归修复）。
	byKey := map[string]*model.TxnReportRow{}
	order := make([]string, 0, len(minuteRows))
	for i := range minuteRows {
		m := &minuteRows[i]
		key := m.AppName + "\x00" + m.TxnType + "\x00" + m.Name
		if base, ok := byKey[key]; ok {
			base.Count += m.Count
			base.ErrorCount += m.ErrorCount
			base.SumUS += m.SumUS
			if m.MinUS > 0 && (base.MinUS == 0 || m.MinUS < base.MinUS) {
				base.MinUS = m.MinUS
			}
			if m.MaxUS > base.MaxUS {
				base.MaxUS = m.MaxUS
			}
			base.Buckets = addBuckets(base.Buckets, m.Buckets)
			continue
		}
		m.TS = hour
		byKey[key] = m
		order = append(order, key)
	}
	// 按首次出现顺序重建输出（确定性）。
	out := make([]model.TxnReportRow, 0, len(order))
	for _, k := range order {
		out = append(out, *byKey[k])
	}
	return out, nil
}

// recomputeErrorHour 同 recomputeTxnHour，sample 取该小时分钟行中
// 首个非空值（按分钟升序，确定性）。
func recomputeErrorHour(ctx context.Context, tx *sql.Tx, hour int64) ([]model.ErrorReportRow, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT ts, app_name, category, type, name, count, sample
FROM error_report_min WHERE ts >= ? AND ts < ? ORDER BY ts ASC`, hour, hour+3600)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read error hour source: %w", err)
	}
	defer rows.Close()
	// 先收集分钟行，再以指针累加（同 recomputeTxnHour 的 R1 修复）。
	minuteRows := make([]model.ErrorReportRow, 0)
	for rows.Next() {
		var m model.ErrorReportRow
		if err := rows.Scan(&m.TS, &m.AppName, &m.Category, &m.Type, &m.Name, &m.Count, &m.Sample); err != nil {
			return nil, fmt.Errorf("sqlite: scan error hour source: %w", err)
		}
		minuteRows = append(minuteRows, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	byKey := map[string]*model.ErrorReportRow{}
	order := make([]string, 0, len(minuteRows))
	for i := range minuteRows {
		m := &minuteRows[i]
		key := m.AppName + "\x00" + m.Category + "\x00" + m.Type + "\x00" + m.Name
		if base, ok := byKey[key]; ok {
			base.Count += m.Count
			if base.Sample == "" {
				base.Sample = m.Sample
			}
			continue
		}
		m.TS = hour
		byKey[key] = m
		order = append(order, key)
	}
	// 按首次出现顺序重建输出（确定性）。
	out := make([]model.ErrorReportRow, 0, len(order))
	for _, k := range order {
		out = append(out, *byKey[k])
	}
	return out, nil
}

// addBuckets 按下标累加耗时分布桶（长度以 model.BucketCount 为准）。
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
	out, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("sqlite: parse cursor %q: %w", v, err)
	}
	return out, true, nil
}

// SetCursor 直接写入聚合游标（运维回填/测试重放；正常聚合路径由
// UpsertAggMinute 在事务内推进）。
func (s *sqliteStore) SetCursor(ctx context.Context, key string, value int64) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO agg_state (key, value) VALUES (?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, strconv.FormatInt(value, 10))
	if err != nil {
		return fmt.Errorf("sqlite: set cursor: %w", err)
	}
	return nil
}
