package model

import "testing"

// TestPercentileSmallSample 是小样本分位的核心回归：改前 target=int64(0.95)=0
// 命中第一个桶（5），改后向上取整到 1 才能落到 [50,100) 桶（75）。
func TestPercentileSmallSample(t *testing.T) {
	buckets := make([]int64, BucketCount)
	buckets[BucketIndex(60_000)]++ // 60ms，桶 [50,100)
	row := TxnReportRow{Count: 1, SumUS: 60_000, Buckets: buckets}
	row.FillStats()

	if row.P95MS != 75 || row.P99MS != 75 {
		t.Errorf("p95/p99 = %v/%v, want 75/75", row.P95MS, row.P99MS)
	}
	if row.AvgMS != 60 {
		t.Errorf("avg = %v, want 60", row.AvgMS)
	}
}

// TestPercentileDistribution 用 total=3 区分新旧实现：
// 改前 p95 target=int64(2.85)=2 → 桶 0（5）；改后 target=ceil(2.85)=3 → 桶 4（350）。
func TestPercentileDistribution(t *testing.T) {
	buckets := make([]int64, BucketCount)
	buckets[0] = 2 // 两个 6ms，桶 [0,10)，中点 5
	buckets[4] = 1 // 一个 300ms，桶 [200,500)，中点 350
	row := TxnReportRow{Count: 3, SumUS: 2*6_000 + 300_000, Buckets: buckets}
	row.FillStats()

	if row.P95MS != 350 {
		t.Errorf("p95 = %v, want 350", row.P95MS)
	}
	if row.P99MS != 350 {
		t.Errorf("p99 = %v, want 350", row.P99MS)
	}
}
