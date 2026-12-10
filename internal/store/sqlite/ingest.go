package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/alomerry/dog/internal/model"
)

// InsertSpans 批量写入 span 及其内嵌事件（单事务原子提交）。
func (s *sqliteStore) InsertSpans(ctx context.Context, spans []model.Span) error {
	if len(spans) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin: %w", err)
	}
	defer tx.Rollback()

	spanStmt, err := tx.PrepareContext(ctx, `
INSERT INTO spans (trace_id, span_id, parent_span_id, app_name, env, host, kind,
	name, txn_type, status, status_msg, start_us, end_us, duration_us, attrs, created_us)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("sqlite: prepare span: %w", err)
	}
	defer spanStmt.Close()

	eventStmt, err := tx.PrepareContext(ctx, `
INSERT INTO span_events (trace_id, span_id, app_name, ts_us, name, event_type, attrs)
VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("sqlite: prepare event: %w", err)
	}
	defer eventStmt.Close()

	created := nowUS()
	for _, sp := range spans {
		if _, err := spanStmt.ExecContext(ctx,
			sp.TraceID, sp.SpanID, sp.ParentSpanID, sp.AppName, sp.Env, sp.Host, sp.Kind,
			sp.Name, sp.TxnType, sp.Status, sp.StatusMsg, sp.StartUS, sp.EndUS, sp.DurationUS,
			sp.Attrs, created,
		); err != nil {
			return fmt.Errorf("sqlite: insert span: %w", err)
		}
		for _, ev := range sp.Events {
			if _, err := eventStmt.ExecContext(ctx,
				sp.TraceID, sp.SpanID, sp.AppName, ev.TSUS, ev.Name, ev.EventType, ev.Attrs,
			); err != nil {
				return fmt.Errorf("sqlite: insert event: %w", err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit: %w", err)
	}
	return nil
}

// InsertMetricPoints 批量写入 metric 数据点（单事务原子提交）。
func (s *sqliteStore) InsertMetricPoints(ctx context.Context, points []model.MetricPoint) error {
	if len(points) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
INSERT INTO metrics (app_name, name, kind, ts_us, value, count, sum, min, max, attrs)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("sqlite: prepare metric: %w", err)
	}
	defer stmt.Close()

	for _, p := range points {
		value := nullableFloat(p.Value, p.HasValue)
		count := sql.NullInt64{}
		if p.HasCount {
			count = sql.NullInt64{Int64: p.Count, Valid: true}
		}
		// number point（gauge/sum）不写 sum，保持 NULL，让 rollup 回退到 value；
		// histogram 只有 HasCount 才写 sum。
		sum := nullableFloat(p.Sum, p.HasCount)
		min := nullableFloat(p.Min, p.HasMin)
		max := nullableFloat(p.Max, p.HasMax)
		if _, err := stmt.ExecContext(ctx,
			p.AppName, p.Name, p.Kind, p.TSUS,
			value, count, sum, min, max, p.Attrs,
		); err != nil {
			return fmt.Errorf("sqlite: insert metric: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit: %w", err)
	}
	return nil
}

func nullableFloat(v float64, valid bool) sql.NullFloat64 {
	return sql.NullFloat64{Float64: v, Valid: valid}
}
