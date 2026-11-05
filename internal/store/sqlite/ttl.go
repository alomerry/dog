package sqlite

import (
	"context"
	"fmt"
)

// DeleteRawBefore 删除早于 cutoffUS（Unix 微秒）的原始数据。
// 聚合报表与游标不受影响。
func (s *sqliteStore) DeleteRawBefore(ctx context.Context, cutoffUS int64) (int64, error) {
	var total int64
	for _, stmt := range []string{
		`DELETE FROM spans WHERE start_us < ?`,
		`DELETE FROM span_events WHERE ts_us < ?`,
		`DELETE FROM metrics WHERE ts_us < ?`,
	} {
		res, err := s.db.ExecContext(ctx, stmt, cutoffUS)
		if err != nil {
			return total, fmt.Errorf("sqlite: ttl delete: %w", err)
		}
		n, err := res.RowsAffected()
		if err == nil {
			total += n
		}
	}
	return total, nil
}
