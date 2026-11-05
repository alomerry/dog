package dog

import (
	"context"
	"regexp"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// 指标上报对齐 cat-go 的三个 LogMetric* 门面，底层映射 OTel 同步仪表：
//   - LogMetricForCount    -> Int64Counter（delta 语义，分钟窗口计数）
//   - LogMetricForDuration -> Float64Histogram（单位 ms）
//   - LogMetricForSum      -> Float64Counter
//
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
	ctr, err := c.intCounter(name)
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
	h, err := c.floatHist(name)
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
	ctr, err := c.floatCounter(name)
	if err != nil {
		return
	}
	ctr.Add(ctx, value)
}

func (c *client) intCounter(name string) (metric.Int64Counter, error) {
	key := "c|" + name
	if v, ok := c.lookup(key); ok {
		return v.(metric.Int64Counter), nil
	}
	ctr, err := c.meter.Int64Counter(sanitizeName(name))
	if err != nil {
		return nil, err
	}
	c.store(key, ctr)
	return ctr, nil
}

func (c *client) floatCounter(name string) (metric.Float64Counter, error) {
	key := "cf|" + name
	if v, ok := c.lookup(key); ok {
		return v.(metric.Float64Counter), nil
	}
	ctr, err := c.meter.Float64Counter(sanitizeName(name))
	if err != nil {
		return nil, err
	}
	c.store(key, ctr)
	return ctr, nil
}

func (c *client) floatHist(name string) (metric.Float64Histogram, error) {
	key := "h|" + name
	if v, ok := c.lookup(key); ok {
		return v.(metric.Float64Histogram), nil
	}
	h, err := c.meter.Float64Histogram(sanitizeName(name), metric.WithUnit("ms"))
	if err != nil {
		return nil, err
	}
	c.store(key, h)
	return h, nil
}

func (c *client) lookup(key string) (any, bool) {
	c.instrMu.Lock()
	defer c.instrMu.Unlock()
	v, ok := c.instruments[key]
	return v, ok
}

func (c *client) store(key string, v any) {
	c.instrMu.Lock()
	defer c.instrMu.Unlock()
	c.instruments[key] = v
}

// metricAttr 允许未来给指标附加维度，v1 预留。
func metricAttr(kv ...string) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		attrs = append(attrs, attribute.String(kv[i], kv[i+1]))
	}
	return attrs
}
