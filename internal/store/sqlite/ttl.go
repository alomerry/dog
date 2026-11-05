package sqlite

import (
	"context"
	"fmt"
	"time"
)

// ttlBatchSize 是单批删除行数：把大删除切成多个短事务，
// 避免首次清理/调小 TTL 时长时间持有写锁饿死 ingest 与聚合（P2-2）。
const ttlBatchSize = 5000

type ttlTarget struct {
	table  string
	col    string // 过滤列：原始表为 *_us（微秒），报表为 ts（秒）
	cutoff int64
}

// DeleteRawBefore 分批删除早于 cutoffUS（Unix 微秒）的原始数据。
func (s *sqliteStore) DeleteRawBefore(ctx context.Context, cutoffUS int64) (int64, error) {
	return s.deleteBatched(ctx, []ttlTarget{
		{table: "spans", col: "start_us", cutoff: cutoffUS},
		{table: "span_events", col: "ts_us", cutoff: cutoffUS},
		{table: "metrics", col: "ts_us", cutoff: cutoffUS},
	})
}

// DeleteReportMinBefore 分批删除早于 cutoffSec（Unix 秒）的分钟粒度报表。
// 小时报表长期保留，不在此清理。
func (s *sqliteStore) DeleteReportMinBefore(ctx context.Context, cutoffSec int64) (int64, error) {
	return s.deleteBatched(ctx, []ttlTarget{
		{table: "txn_report_min", col: "ts", cutoff: cutoffSec},
		{table: "error_report_min", col: "ts", cutoff: cutoffSec},
	})
}

// deleteBatched 逐表循环分批删除：每批是独立短事务
// （DELETE ... WHERE rowid IN (SELECT rowid ... LIMIT n)，modernc 无
// DELETE LIMIT 编译选项），批间显式让出写锁。
func (s *sqliteStore) deleteBatched(ctx context.Context, targets []ttlTarget) (int64, error) {
	var total int64
	for _, t := range targets {
		for {
			res, err := s.db.ExecContext(ctx, fmt.Sprintf(
				`DELETE FROM %s WHERE rowid IN (SELECT rowid FROM %s WHERE %s < ? LIMIT %d)`,
				t.table, t.table, t.col, ttlBatchSize), t.cutoff)
			if err != nil {
				return total, fmt.Errorf("sqlite: ttl delete %s: %w", t.table, err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return total, fmt.Errorf("sqlite: ttl rows affected %s: %w", t.table, err)
			}
			total += n
			if n < ttlBatchSize {
				break
			}
			// 批间让出写锁（10ms），给 ingest/聚合留出窗口。
			select {
			case <-ctx.Done():
				return total, ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	return total, nil
}
