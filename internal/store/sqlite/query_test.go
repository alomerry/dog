package sqlite

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store"
)

// TestTxnReportHourFromFloor 守卫小时报表默认窗口 bug：
// hour 行 ts 为整点，from 落在小时中间（HH:02）时必须 floor 到整点才能包含该小时桶。
// 固定整点 H，不依赖 time.Now()，修复前必失败（H:00 < from）。
func TestTxnReportHourFromFloor(t *testing.T) {
	st, err := Open(Options{DBPath: filepath.Join(t.TempDir(), "dog.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()

	const hour int64 = 1_699_999_200 // 固定整点（可被 3600 整除）
	minute := hour + 60
	buckets := make([]int64, model.BucketCount)
	buckets[0] = 1 // 任意桶，仅需 count=1
	if err := st.UpsertAggMinute(context.Background(), store.AggMinuteBatch{
		CursorKey: "test",
		Minute:    minute,
		TxnMin: []model.TxnReportRow{{
			TS: minute, AppName: "test", TxnType: "URL", Name: "GET /x",
			Count: 1, SumUS: 1000, MinUS: 1000, MaxUS: 1000, Buckets: buckets,
		}},
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	// from = H+2min：不 floor 时 H:00 行会被过滤。
	rows, err := st.TxnReport(context.Background(), model.ReportQuery{
		App:         "test",
		Granularity: string(store.GranularityHour),
		FromUS:      (hour + 120) * 1_000_000,
		ToUS:        (hour + 1800) * 1_000_000,
	})
	if err != nil {
		t.Fatalf("txn report: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("hour rows = %d, want 1 (from 需 floor 到整点)", len(rows))
	}
	if rows[0].TS != hour {
		t.Errorf("row ts = %d, want %d", rows[0].TS, hour)
	}

	// floor 只作用于 hour：min 粒度同窗口应查不到（分钟行 ts=H+60 < from=H+120）。
	minRows, err := st.TxnReport(context.Background(), model.ReportQuery{
		App:         "test",
		Granularity: string(store.GranularityMin),
		FromUS:      (hour + 120) * 1_000_000,
		ToUS:        (hour + 1800) * 1_000_000,
	})
	if err != nil {
		t.Fatalf("txn report min: %v", err)
	}
	if len(minRows) != 0 {
		t.Errorf("min rows = %d, want 0 (floor 不应作用于 min)", len(minRows))
	}
}
