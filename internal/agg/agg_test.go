package agg

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store/sqlite"
)

// TestAggregateMinuteIdempotent 验证聚合重放幂等（P1-1 配套测试）：
// 同一窗口重复聚合（含游标回拨的崩溃恢复重放），报表结果不变、不翻倍。
func TestAggregateMinuteIdempotent(t *testing.T) {
	s, err := sqlite.Open(sqlite.Options{DBPath: filepath.Join(t.TempDir(), "dog.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer s.Close()
	ctx := context.Background()

	// 构造已完成分钟窗口内的 3 个 span：同事务名 3 次（1 次错误）。
	minute := time.Now().Add(-5 * time.Minute).Unix()
	minute -= minute % 60
	startUS := minute * 1_000_000
	spans := []model.Span{
		{TraceID: "t1", SpanID: "s1", AppName: "app-a", Name: "GET /x", TxnType: "URL",
			StartUS: startUS, EndUS: startUS + 100_000, DurationUS: 100_000},
		{TraceID: "t2", SpanID: "s2", AppName: "app-a", Name: "GET /x", TxnType: "URL",
			StartUS: startUS + 1_000, EndUS: startUS + 200_000, DurationUS: 200_000},
		{TraceID: "t3", SpanID: "s3", AppName: "app-a", Name: "GET /x", TxnType: "URL",
			Status: 2, StatusMsg: "timeout",
			StartUS: startUS + 2_000, EndUS: startUS + 300_000, DurationUS: 300_000},
	}
	if err := s.InsertSpans(ctx, spans); err != nil {
		t.Fatalf("insert: %v", err)
	}

	w := New(s, nil)
	minQ := model.ReportQuery{
		Granularity: "min", App: "app-a", Type: "URL", Name: "GET /x",
		FromUS: minute * 1_000_000, ToUS: (minute + 60) * 1_000_000,
	}
	hour := minute - minute%3600
	hourQ := minQ
	hourQ.Granularity = "hour"
	hourQ.FromUS = int64(hour) * 1_000_000
	hourQ.ToUS = int64(hour+3600) * 1_000_000
	errQ := minQ

	snapshot := func() ([]model.TxnReportRow, []model.TxnReportRow, []model.ErrorReportRow) {
		t.Helper()
		minRows, err := s.TxnReport(ctx, minQ)
		if err != nil {
			t.Fatalf("txn report min: %v", err)
		}
		hourRows, err := s.TxnReport(ctx, hourQ)
		if err != nil {
			t.Fatalf("txn report hour: %v", err)
		}
		errRows, err := s.ErrorReport(ctx, errQ)
		if err != nil {
			t.Fatalf("error report: %v", err)
		}
		return minRows, hourRows, errRows
	}

	assertCounts := func(minRows, hourRows []model.TxnReportRow, errRows []model.ErrorReportRow) {
		t.Helper()
		if len(minRows) != 1 {
			t.Fatalf("min rows = %d, want 1", len(minRows))
		}
		r := minRows[0]
		if r.Count != 3 || r.ErrorCount != 1 || r.SumUS != 600_000 {
			t.Fatalf("min row = %+v, want count=3 error=1 sumUs=600000", r)
		}
		if len(hourRows) != 1 || hourRows[0].Count != 3 || hourRows[0].ErrorCount != 1 {
			t.Fatalf("hour rows = %+v, want single row count=3 error=1", hourRows)
		}
		// 小时桶 = 分钟行重算：分布桶计数一致。
		if !reflect.DeepEqual(minRows[0].Buckets, hourRows[0].Buckets) {
			t.Fatalf("hour buckets != minute buckets: %v vs %v", hourRows[0].Buckets, minRows[0].Buckets)
		}
		if len(errRows) != 1 || errRows[0].Count != 1 || errRows[0].Sample != "timeout" {
			t.Fatalf("error rows = %+v, want single span-error with sample timeout", errRows)
		}
	}

	// 首次聚合。
	if err := w.AggregateMinute(ctx, minute); err != nil {
		t.Fatalf("first aggregate: %v", err)
	}
	min1, hour1, err1 := snapshot()
	assertCounts(min1, hour1, err1)

	// 重放同一分钟（幂等：覆盖写重算，不翻倍）。
	if err := w.AggregateMinute(ctx, minute); err != nil {
		t.Fatalf("replay aggregate: %v", err)
	}
	min2, hour2, err2 := snapshot()
	if !reflect.DeepEqual(min1, min2) {
		t.Fatalf("replay changed min rows:\nfirst=%+v\nsecond=%+v", min1, min2)
	}
	if !reflect.DeepEqual(hour1, hour2) {
		t.Fatalf("replay changed hour rows:\nfirst=%+v\nsecond=%+v", hour1, hour2)
	}
	if !reflect.DeepEqual(err1, err2) {
		t.Fatalf("replay changed error rows:\nfirst=%+v\nsecond=%+v", err1, err2)
	}

	// 模拟崩溃恢复：游标回拨到上一分钟，CatchUp 会重放该分钟
	//（先聚合空窗口，再重算目标分钟）；结果仍不变。
	if err := s.SetCursor(ctx, minuteCursorKey, minute-60); err != nil {
		t.Fatalf("rewind cursor: %v", err)
	}
	w.CatchUp(ctx)
	min3, hour3, err3 := snapshot()
	if !reflect.DeepEqual(min1, min3) {
		t.Fatalf("cursor-rewind replay changed min rows:\nfirst=%+v\nsecond=%+v", min1, min3)
	}
	if !reflect.DeepEqual(hour1, hour3) {
		t.Fatalf("cursor-rewind replay changed hour rows:\nfirst=%+v\nsecond=%+v", hour1, hour3)
	}
	if !reflect.DeepEqual(err1, err3) {
		t.Fatalf("cursor-rewind replay changed error rows:\nfirst=%+v\nsecond=%+v", err1, err3)
	}
}
