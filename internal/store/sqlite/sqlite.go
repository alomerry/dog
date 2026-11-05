// Package sqlite 是 store.Store 的默认实现，基于 modernc.org/sqlite
// （纯 Go、免 CGO），WAL 模式。单库存储：
//
//	原始数据（TTL 滚动清理，时间戳微秒）：spans / span_events / metrics
//	聚合报表（分钟粒度有 TTL，小时粒度长期保留；ts 列为 Unix 秒）：
//	                      txn_report_min / txn_report_hour
//	                      error_report_min / error_report_hour
//	状态：agg_state（聚合游标，Unix 秒）
//
// schema 由 PRAGMA user_version 驱动的有序迁移管理（见 migrations）。
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// defaultMaxOpenConns 是未显式配置时的连接池上限：配合 _txlock=immediate
// 让写事务以立即锁方式排队，避免共享锁升级死锁面（P2-1）。
const defaultMaxOpenConns = 4

// Options 控制打开行为。
type Options struct {
	// DBPath SQLite 文件路径，父目录不存在会自动创建。
	DBPath string
	// MaxOpenConns 连接池上限，<=0 时使用 defaultMaxOpenConns。
	MaxOpenConns int
}

type sqliteStore struct {
	db *sql.DB
}

// Open 打开（或创建）SQLite 数据库并执行 schema 迁移。
func Open(opt Options) (*sqliteStore, error) {
	if opt.DBPath == "" {
		return nil, fmt.Errorf("sqlite: db path is required")
	}
	if dir := filepath.Dir(opt.DBPath); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("sqlite: create data dir: %w", err)
		}
	}
	// _txlock=immediate：写事务以 BEGIN IMMEDIATE 获取写锁，消除
	// "共享锁→保留锁"升级死锁面；busy_timeout 负责排队等待。
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_txlock=immediate", opt.DBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlite: open: %w", err)
	}
	if opt.MaxOpenConns <= 0 {
		opt.MaxOpenConns = defaultMaxOpenConns
	}
	db.SetMaxOpenConns(opt.MaxOpenConns)
	s := &sqliteStore{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close 关闭数据库连接。
func (s *sqliteStore) Close() error { return s.db.Close() }

// migration 是单个有序 schema 版本；历史版本内容一经发布禁止修改，
// schema 变更一律追加新版本。
type migration struct {
	version int
	sql     string
}

// schemaV1 是初始 schema（原始表时间戳列单位为 Unix 微秒；报表表 ts
// 列为 Unix 秒——秒/微秒按表族区分，见包注释）。
const schemaV1 = `
CREATE TABLE IF NOT EXISTS spans (
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	trace_id      TEXT    NOT NULL,
	span_id       TEXT    NOT NULL,
	parent_span_id TEXT   NOT NULL DEFAULT '',
	app_name      TEXT    NOT NULL,
	env           TEXT    NOT NULL DEFAULT '',
	host          TEXT    NOT NULL DEFAULT '',
	kind          INTEGER NOT NULL DEFAULT 0,
	name          TEXT    NOT NULL,
	txn_type      TEXT    NOT NULL DEFAULT 'Custom',
	status        INTEGER NOT NULL DEFAULT 0,
	status_msg    TEXT    NOT NULL DEFAULT '',
	start_us      INTEGER NOT NULL,
	end_us        INTEGER NOT NULL,
	duration_us   INTEGER NOT NULL,
	attrs         TEXT    NOT NULL DEFAULT '{}',
	created_us    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_spans_trace    ON spans(trace_id);
CREATE INDEX IF NOT EXISTS idx_spans_time     ON spans(start_us);
CREATE INDEX IF NOT EXISTS idx_spans_app_time ON spans(app_name, start_us);

CREATE TABLE IF NOT EXISTS span_events (
	id        INTEGER PRIMARY KEY AUTOINCREMENT,
	trace_id  TEXT    NOT NULL,
	span_id   TEXT    NOT NULL,
	app_name  TEXT    NOT NULL,
	ts_us     INTEGER NOT NULL,
	name      TEXT    NOT NULL,
	event_type TEXT   NOT NULL DEFAULT 'Event',
	attrs     TEXT    NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_span_events_trace ON span_events(trace_id);
CREATE INDEX IF NOT EXISTS idx_span_events_query ON span_events(app_name, event_type, name, ts_us);
CREATE INDEX IF NOT EXISTS idx_span_events_time  ON span_events(ts_us);

CREATE TABLE IF NOT EXISTS metrics (
	id        INTEGER PRIMARY KEY AUTOINCREMENT,
	app_name  TEXT    NOT NULL,
	name      TEXT    NOT NULL,
	kind      TEXT    NOT NULL,
	ts_us     INTEGER NOT NULL,
	value     REAL,
	count     INTEGER,
	sum       REAL,
	min       REAL,
	max       REAL,
	attrs     TEXT    NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_metrics_query ON metrics(app_name, name, ts_us);
CREATE INDEX IF NOT EXISTS idx_metrics_time  ON metrics(ts_us);

CREATE TABLE IF NOT EXISTS txn_report_min (
	ts         INTEGER NOT NULL,
	app_name   TEXT    NOT NULL,
	txn_type   TEXT    NOT NULL,
	name       TEXT    NOT NULL,
	count      INTEGER NOT NULL DEFAULT 0,
	error_count INTEGER NOT NULL DEFAULT 0,
	sum_us     INTEGER NOT NULL DEFAULT 0,
	min_us     INTEGER NOT NULL DEFAULT 0,
	max_us     INTEGER NOT NULL DEFAULT 0,
	buckets    TEXT    NOT NULL DEFAULT '[]',
	PRIMARY KEY (ts, app_name, txn_type, name)
);
CREATE TABLE IF NOT EXISTS txn_report_hour (
	ts         INTEGER NOT NULL,
	app_name   TEXT    NOT NULL,
	txn_type   TEXT    NOT NULL,
	name       TEXT    NOT NULL,
	count      INTEGER NOT NULL DEFAULT 0,
	error_count INTEGER NOT NULL DEFAULT 0,
	sum_us     INTEGER NOT NULL DEFAULT 0,
	min_us     INTEGER NOT NULL DEFAULT 0,
	max_us     INTEGER NOT NULL DEFAULT 0,
	buckets    TEXT    NOT NULL DEFAULT '[]',
	PRIMARY KEY (ts, app_name, txn_type, name)
);
CREATE TABLE IF NOT EXISTS error_report_min (
	ts         INTEGER NOT NULL,
	app_name   TEXT    NOT NULL,
	category   TEXT    NOT NULL,
	type       TEXT    NOT NULL,
	name       TEXT    NOT NULL,
	count      INTEGER NOT NULL DEFAULT 0,
	sample     TEXT    NOT NULL DEFAULT '',
	PRIMARY KEY (ts, app_name, category, type, name)
);
CREATE TABLE IF NOT EXISTS error_report_hour (
	ts         INTEGER NOT NULL,
	app_name   TEXT    NOT NULL,
	category   TEXT    NOT NULL,
	type       TEXT    NOT NULL,
	name       TEXT    NOT NULL,
	count      INTEGER NOT NULL DEFAULT 0,
	sample     TEXT    NOT NULL DEFAULT '',
	PRIMARY KEY (ts, app_name, category, type, name)
);
CREATE TABLE IF NOT EXISTS agg_state (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
`

// migrations 有序迁移列表：
//   - v1：初始 schema（含单列 trace 索引，保持与既有库兼容）；
//   - v2：trace 查询索引升级为 (trace_id, start_us) 复合索引，
//     使 ORDER BY start_us 可直接命中索引避免额外排序（P3-12）。
var migrations = []migration{
	{version: 1, sql: schemaV1},
	{version: 2, sql: `
DROP INDEX IF EXISTS idx_spans_trace;
CREATE INDEX IF NOT EXISTS idx_spans_trace ON spans(trace_id, start_us);
`},
}

// migrate 按 PRAGMA user_version 依次执行未应用迁移；
// 每个版本在独立事务内执行（schema 变更 + 版本号原子生效）。
func (s *sqliteStore) migrate() error {
	var current int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&current); err != nil {
		return fmt.Errorf("sqlite: read user_version: %w", err)
	}
	for _, m := range migrations {
		if m.version <= current {
			continue
		}
		tx, err := s.db.BeginTx(context.Background(), nil)
		if err != nil {
			return fmt.Errorf("sqlite: begin migrate v%d: %w", m.version, err)
		}
		if _, err := tx.Exec(m.sql); err != nil {
			tx.Rollback()
			return fmt.Errorf("sqlite: migrate v%d: %w", m.version, err)
		}
		// PRAGMA 不支持参数绑定；版本号来自代码内常量，无注入面。
		if _, err := tx.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, m.version)); err != nil {
			tx.Rollback()
			return fmt.Errorf("sqlite: set user_version v%d: %w", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("sqlite: commit migrate v%d: %w", m.version, err)
		}
	}
	return nil
}

func nowUS() int64 { return time.Now().UnixMicro() }
