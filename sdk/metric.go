package dog

import (
	"context"
	"regexp"
	"time"

	"go.opentelemetry.io/otel/metric"
)

// 指标上报对齐 cat-go 的三个 LogMetric* 门面，底层映射 OTel 同步仪表：
//   - LogMetricForCount    -> Int64Counter（delta 语义，分钟窗口计数）
//   - LogMetricForDuration -> Float64Histogram（单位 ms）
//   - LogMetricForSum      -> Float64Counter
//
// 同名仪表由 otel meter 内部缓存（并发安全，重复创建返回同一实例），
// server 端按分钟聚合出 count/sum/avg/min/max。

var invalidInstrChars = regexp.MustCompile(`[^a-zA-Z0-9_./-]+`)

// sanitizeName 将 cat 风格的自由命名规整为 OTel 合法指标名。
func sanitizeName(name string) string {
	return invalidInstrChars.ReplaceAllString(name, "_")
}

// LogMetricForCount 计数：dog.LogMetricForCount(ctx, "order.created")。
func LogMetricForCount(ctx context.Context, name string) {
	c := current()
	if c == nil {
		return
	}
	ctr, err := c.meter.Int64Counter(sanitizeName(name))
	if err != nil {
		return
	}
	ctr.Add(ctx, 1)
}

// LogMetricForDuration 记录耗时分布（毫秒）：dog.LogMetricForDuration(ctx, "rpc.cost", 35*time.Millisecond)。
func LogMetricForDuration(ctx context.Context, name string, d time.Duration) {
	c := current()
	if c == nil {
		return
	}
	h, err := c.meter.Float64Histogram(sanitizeName(name), metric.WithUnit("ms"))
	if err != nil {
		return
	}
	h.Record(ctx, float64(d.Milliseconds()))
}

// LogMetricForSum 累加值：dog.LogMetricForSum(ctx, "order.amount", 99.9)。
func LogMetricForSum(ctx context.Context, name string, value float64) {
	c := current()
	if c == nil {
		return
	}
	ctr, err := c.meter.Float64Counter(sanitizeName(name))
	if err != nil {
		return
	}
	ctr.Add(ctx, value)
}
