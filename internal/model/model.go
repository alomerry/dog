// Package model 定义 dog server 内部的规范化数据模型：
// OTLP 上报经 ingest 解码为这里的结构，再经 Store 落库与聚合。
package model

import "math"

// Span 是规范化后的 span 记录（一个 Transaction 对应一条）。
type Span struct {
	TraceID      string `json:"traceId"`
	SpanID       string `json:"spanId"`
	ParentSpanID string `json:"parentSpanId,omitempty"`
	AppName      string `json:"app"`
	Env          string `json:"env,omitempty"`
	Host         string `json:"host,omitempty"`
	Kind         int32  `json:"kind"`
	Name         string `json:"name"`
	// TxnType 是 CAT 语义里的 Transaction type（URL/RPC/Cache 等），
	// 来自 SDK 约定属性 dog.transaction.type，普通 OTel span 按 kind 推断。
	TxnType    string `json:"type"`
	Status     int32  `json:"status"` // 0 UNSET / 1 OK / 2 ERROR
	StatusMsg  string `json:"statusMsg,omitempty"`
	StartUS    int64  `json:"startUs"` // Unix 微秒
	EndUS      int64  `json:"endUs"`
	DurationUS int64  `json:"durationUs"`
	Attrs      string `json:"attrs,omitempty"` // JSON object
	// Events 是该 span 携带的 span event（含 LogEvent / LogError），随 span 一起落库。
	Events []SpanEvent `json:"events,omitempty"`
}

// SpanEvent 是 span 上的事件记录。
type SpanEvent struct {
	TraceID   string `json:"traceId"`
	SpanID    string `json:"spanId"`
	AppName   string `json:"app"`
	TSUS      int64  `json:"tsUs"`
	Name      string `json:"name"`
	EventType string `json:"type"` // dog 约定属性 dog.event.type，默认 Event；Error 表示错误事件
	Attrs     string `json:"attrs,omitempty"`
}

// MetricPoint 是单个 metric 数据点。
// kind 决定字段语义：
//   - gauge:  Value
//   - sum:    Value
//   - histogram: Count/Sum/Min/Max（Min/Max 可能为 nil）
type MetricPoint struct {
	AppName  string  `json:"app"`
	Name     string  `json:"name"`
	Kind     string  `json:"kind"` // gauge | sum | histogram
	TSUS     int64   `json:"tsUs"`
	Value    float64 `json:"value,omitempty"`
	HasValue bool    `json:"-"`
	Count    int64   `json:"count,omitempty"`
	HasCount bool    `json:"-"`
	Sum      float64 `json:"sum,omitempty"`
	Min      float64 `json:"min,omitempty"`
	HasMin   bool    `json:"-"`
	Max      float64 `json:"max,omitempty"`
	HasMax   bool    `json:"-"`
	Attrs    string  `json:"attrs,omitempty"`
}

// BucketBoundsMS 是耗时分布（line 分布）的固定桶上界（毫秒），
// 借鉴 CAT 的响应时间分桶：N 个上界产生 N+1 个桶 ——
// 桶 0 为 "< 上界0"，桶 i 为 "[上界i-1, 上界i)"，最后桶为 ">= 最后上界"。
// 聚合时按 duration 落桶，查询侧由桶计数计算 p95/p99。
var BucketBoundsMS = []int64{10, 50, 100, 200, 500, 1000, 2000, 5000}

// BucketCount 是耗时分布桶总数。
var BucketCount = len(BucketBoundsMS) + 1

// BucketIndex 返回 durationUS（微秒）所属桶下标。
func BucketIndex(durationUS int64) int {
	ms := durationUS / 1000
	if ms < 0 {
		ms = 0
	}
	for i, ub := range BucketBoundsMS {
		if ms < ub {
			return i
		}
	}
	return len(BucketBoundsMS)
}

// TxnRawRow 是聚合 worker 从原始 spans 表按分钟窗口算出的分组中间结果。
type TxnRawRow struct {
	AppName    string
	TxnType    string
	Name       string
	Count      int64
	ErrorCount int64
	SumUS      int64
	MinUS      int64
	MaxUS      int64
	Buckets    []int64 // 固定耗时分布桶计数（见 BucketBoundsMS）
}

// TxnReportRow 是 Transaction 报表行（分钟/小时粒度通用）。
type TxnReportRow struct {
	TS         int64   `json:"ts"` // 分钟或小时桶起始的 Unix 秒
	AppName    string  `json:"app"`
	TxnType    string  `json:"type"`
	Name       string  `json:"name"`
	Count      int64   `json:"count"`
	ErrorCount int64   `json:"errorCount"`
	SumUS      int64   `json:"sumUs"`
	MinUS      int64   `json:"minUs"`
	MaxUS      int64   `json:"maxUs"`
	AvgMS      float64 `json:"avgMs"`
	P95MS      float64 `json:"p95Ms"`
	P99MS      float64 `json:"p99Ms"`
	Buckets    []int64 `json:"-"`
}

// FillStats 基于 SumUS/Count 与耗时分布桶计算 Avg/P95/P99（毫秒）。
// P95/P99 为桶中点近似值（与 CAT 的分位线展示方式一致）。
func (r *TxnReportRow) FillStats() {
	if r.Count > 0 {
		r.AvgMS = float64(r.SumUS) / float64(r.Count) / 1000
	}
	r.P95MS = percentileMS(r.Buckets, 0.95)
	r.P99MS = percentileMS(r.Buckets, 0.99)
}

func percentileMS(buckets []int64, p float64) float64 {
	var total int64
	for _, c := range buckets {
		total += c
	}
	if total == 0 {
		return 0
	}
	// 向上取整，且至少为 1：total*p 常 < 1（小样本），直接截断会得 0，
	// 导致 cum >= 0 永远命中第一个桶、分位线退化到最小桶。
	target := max(int64(math.Ceil(p*float64(total))), 1)
	var cum int64
	for i, c := range buckets {
		cum += c
		if cum >= target {
			return bucketMidpointMS(i)
		}
	}
	return 0
}

func bucketMidpointMS(i int) float64 {
	switch {
	case i <= 0:
		return float64(BucketBoundsMS[0]) / 2
	case i >= len(BucketBoundsMS):
		return float64(BucketBoundsMS[len(BucketBoundsMS)-1])
	default:
		return float64(BucketBoundsMS[i-1]+BucketBoundsMS[i]) / 2
	}
}

// ErrorRawRow 是聚合 worker 从原始表算出的错误分组中间结果。
type ErrorRawRow struct {
	AppName  string
	Category string // span | event
	Type     string // span: TxnType；event: EventType
	Name     string // span: span name；event: event name
	Count    int64
	Sample   string // 一条代表性错误信息
}

// ErrorReportRow 是报错大盘行（分钟/小时粒度通用）。
type ErrorReportRow struct {
	TS       int64  `json:"ts"`
	AppName  string `json:"app"`
	Category string `json:"category"`
	Type     string `json:"type"`
	Name     string `json:"name"`
	Count    int64  `json:"count"`
	Sample   string `json:"sample,omitempty"`
}

// MetricRollupRow 是指标按分钟聚合的报表行。
type MetricRollupRow struct {
	TS    int64   `json:"ts"` // 分钟桶起始 Unix 秒
	App   string  `json:"app"`
	Name  string  `json:"name"`
	Kind  string  `json:"kind"`
	Count float64 `json:"count"`
	Sum   float64 `json:"sum"`
	Avg   float64 `json:"avg"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
}

// ReportQuery 是报表查询参数。
type ReportQuery struct {
	App         string
	Type        string
	Name        string
	Granularity string // "min" | "hour"
	FromUS      int64
	ToUS        int64
}

// EventQuery 是事件查询参数。
type EventQuery struct {
	App    string
	Type   string
	Name   string
	FromUS int64
	ToUS   int64
	Limit  int
}

// MetricQuery 是指标查询参数。
type MetricQuery struct {
	App    string
	Name   string
	FromUS int64
	ToUS   int64
}
