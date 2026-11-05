package sqlite

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestMigrateVersion 验证 user_version 迁移骨架（P3-11/P3-12）：
// 全新库按序应用全部迁移并推进版本号；v2 复合索引存在；
// 同库重复打开（等价服务重启）迁移幂等。
func TestMigrateVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dog.db")
	s, err := Open(Options{DBPath: path})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if version != migrations[len(migrations)-1].version {
		t.Errorf("user_version = %d, want %d", version, migrations[len(migrations)-1].version)
	}

	var idxSQL string
	err = s.db.QueryRow(
		`SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_spans_trace'`).Scan(&idxSQL)
	if err != nil {
		t.Fatalf("composite index missing: %v", err)
	}
	// v2 之后应为 (trace_id, start_us) 复合索引。
	if !strings.Contains(strings.ToUpper(idxSQL), "IDX_SPANS_TRACE ON SPANS(TRACE_ID, START_US)") {
		t.Errorf("index sql = %q, want composite (trace_id, start_us)", idxSQL)
	}
	s.Close()

	// 同库再次 Open：迁移幂等（无已应用版本重放）。
	s2, err := Open(Options{DBPath: path})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
}
