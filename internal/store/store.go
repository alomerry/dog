// Package store 定义 dog server 的存储层抽象。
//
// 接口按真实调用方拆分为三块：
//   - IngestStore：OTLP 接收端写入原始数据；
//   - AggStore：聚合 worker 读取分钟窗口原始数据并写报表；
//   - QueryStore：REST 查询 API 读取报表与原始数据。
//
// 默认实现为 internal/store/sqlite（modernc.org/sqlite，纯 Go 免 CGO），
// 未来可替换为外接存储实现而不影响 ingest/agg/api 逻辑。
package store

import (
	"context"

	"github.com/alomerry/dog/internal/model"
)

// Granularity 表示报表粒度。
type Granularity string

const (
	GranularityMin  Granularity = "min"
	GranularityHour Granularity = "hour"
)

// IngestStore 供 OTLP 接收端写入原始数据。实现必须保证批次原子性。
type IngestStore interface {
	InsertSpans(ctx context.Context, spans []model.Span) error
	InsertMetricPoints(ctx context.Context, points []model.MetricPoint) error
}

// AggMinuteBatch 是单个分钟窗口的聚合写入批次。
type AggMinuteBatch struct {
	// CursorKey 聚合游标 key（写入值为 Minute）。
	CursorKey string
	// Minute 本次聚合的分钟窗口起点（Unix 秒，分钟对齐）。
	Minute int64
	// TxnMin / ErrMin 是该窗口按原始数据整窗口重算出的分钟报表行（覆盖写）。
	TxnMin []model.TxnReportRow
	ErrMin []model.ErrorReportRow
}

// AggStore 供聚合 worker 读写聚合数据。
type AggStore interface {
	// AggTxnRaw 返回 [fromUS, toUS) 窗口内按 app/type/name 分组的
	// 事务统计（含耗时分布桶）。
	AggTxnRaw(ctx context.Context, fromUS, toUS int64) ([]model.TxnRawRow, error)
	// AggErrorRaw 返回窗口内的错误分组统计（error span + error 事件）。
	AggErrorRaw(ctx context.Context, fromUS, toUS int64) ([]model.ErrorRawRow, error)
	// UpsertAggMinute 原子提交单个分钟窗口的聚合结果：
	// 分钟报表覆盖写（excluded.* 整窗口重算，非累加合并）+
	// 小时桶由该小时全部分钟行重算覆盖 + 游标推进，
	// 全部在同一存储事务内提交；任一步失败整体回滚，
	// 因此同一窗口重放（崩溃恢复/重跑）结果幂等、不会翻倍。
	UpsertAggMinute(ctx context.Context, b AggMinuteBatch) error
	// GetCursor 读取聚合游标（Unix 秒，分钟对齐）。
	GetCursor(ctx context.Context, key string) (int64, bool, error)
	// SetCursor 直接推进/回拨游标（运维回填、测试重放用）。
	SetCursor(ctx context.Context, key string, value int64) error
}

// QueryStore 供 REST 查询 API 使用。
type QueryStore interface {
	ListApps(ctx context.Context) ([]string, error)
	// ListTxnNames 返回 app 下出现的 (type, name) 组合。
	ListTxnNames(ctx context.Context, app string) ([]model.TxnReportRow, error)
	TxnReport(ctx context.Context, q model.ReportQuery) ([]model.TxnReportRow, error)
	ErrorReport(ctx context.Context, q model.ReportQuery) ([]model.ErrorReportRow, error)
	// Trace 返回 traceId 对应全部 span（含事件），按 start 时间升序。
	Trace(ctx context.Context, traceID string) ([]model.Span, error)
	ListEvents(ctx context.Context, q model.EventQuery) ([]model.SpanEvent, error)
	ListMetrics(ctx context.Context, q model.MetricQuery) ([]model.MetricPoint, error)
	MetricRollup(ctx context.Context, q model.MetricQuery) ([]model.MetricRollupRow, error)
}

// MaintenanceStore 供 TTL 清理等后台维护任务使用。
type MaintenanceStore interface {
	// DeleteRawBefore 分批删除早于 cutoffUS（Unix 微秒）的原始数据
	// （spans/span_events/metrics），返回删除行数。
	DeleteRawBefore(ctx context.Context, cutoffUS int64) (int64, error)
	// DeleteReportMinBefore 分批删除早于 cutoffSec（Unix 秒）的分钟粒度
	// 报表（txn_report_min / error_report_min）；小时报表长期保留。
	DeleteReportMinBefore(ctx context.Context, cutoffSec int64) (int64, error)
}

// Store 是 server 的完整存储接口。
type Store interface {
	IngestStore
	AggStore
	QueryStore
	MaintenanceStore
	Close() error
}
