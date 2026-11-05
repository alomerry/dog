// Package otlptest 提供测试用的 OTLP/HTTP 假接收端：捕获上报请求并解码，
// 支持模拟服务端故障（FailNext），供 SDK 门面、中间件与缓冲测试复用。
package otlptest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"

	metriccol "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracecol "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// Collector 是线程安全的 OTLP 假接收端。
type Collector struct {
	mu           sync.Mutex
	traceBodies  [][]byte
	metricBodies [][]byte
	failNext     int
	Srv          *httptest.Server
}

// New 创建并启动假接收端，用完须调用 Close。
func New() *Collector {
	c := &Collector{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/x-protobuf")
		if c.reject(&c.failNext) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		c.mu.Lock()
		c.traceBodies = append(c.traceBodies, body)
		c.mu.Unlock()
		w.Write(mustMarshal(&tracecol.ExportTraceServiceResponse{}))
	})
	mux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/x-protobuf")
		if c.reject(&c.failNext) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		c.mu.Lock()
		c.metricBodies = append(c.metricBodies, body)
		c.mu.Unlock()
		w.Write(mustMarshal(&metriccol.ExportMetricsServiceResponse{}))
	})
	c.Srv = httptest.NewServer(mux)
	return c
}

func (c *Collector) reject(n *int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if *n > 0 {
		*n--
		return true
	}
	return false
}

// FailNext 使接下来 n 个请求返回 500（模拟服务不可达）。
func (c *Collector) FailNext(n int) {
	c.mu.Lock()
	c.failNext = n
	c.mu.Unlock()
}

func (c *Collector) bodies(dst *[][]byte) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(*dst))
	copy(out, *dst)
	return out
}

// Traces 解码全部已捕获的 trace 上报。
func (c *Collector) Traces() []*tracecol.ExportTraceServiceRequest {
	var out []*tracecol.ExportTraceServiceRequest
	for _, b := range c.bodies(&c.traceBodies) {
		req := &tracecol.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(b, req); err == nil {
			out = append(out, req)
		}
	}
	return out
}

// Metrics 解码全部已捕获的 metrics 上报。
func (c *Collector) Metrics() []*metriccol.ExportMetricsServiceRequest {
	var out []*metriccol.ExportMetricsServiceRequest
	for _, b := range c.bodies(&c.metricBodies) {
		req := &metriccol.ExportMetricsServiceRequest{}
		if err := proto.Unmarshal(b, req); err == nil {
			out = append(out, req)
		}
	}
	return out
}

// Spans 展平返回全部捕获到的 span。
func (c *Collector) Spans() []*SpanMeta {
	var out []*SpanMeta
	for _, req := range c.Traces() {
		for _, rs := range req.ResourceSpans {
			app := attrValue(rs.Resource.GetAttributes(), "service.name")
			for _, ss := range rs.ScopeSpans {
				for _, s := range ss.Spans {
					out = append(out, &SpanMeta{
						TraceID:      hexEncode(s.GetTraceId()),
						SpanID:       hexEncode(s.GetSpanId()),
						ParentSpanID: hexEncode(s.GetParentSpanId()),
						Name:         s.GetName(),
						App:          app,
						Status:       int(s.GetStatus().GetCode()),
						TxnType:      attrValue(s.GetAttributes(), "dog.transaction.type"),
						Attrs:        s.GetAttributes(),
						Events:       s.GetEvents(),
						TraceIDBytes: s.GetTraceId(),
						SpanIDBytes:  s.GetSpanId(),
					})
				}
			}
		}
	}
	return out
}

// SpanMeta 是测试断言用的 span 摘要。
type SpanMeta struct {
	TraceID, SpanID, ParentSpanID string
	Name, App, TxnType            string
	Status                        int
	Attrs                         []*commonpb.KeyValue
	Events                        []*tracepb.Span_Event
	TraceIDBytes, SpanIDBytes     []byte
}

// FindSpan 按名称查找 span。
func (c *Collector) FindSpan(name string) *SpanMeta {
	for _, s := range c.Spans() {
		if s.Name == name {
			return s
		}
	}
	return nil
}

// MetricCount 断言辅助：返回指定指标的 sum/histogram 点总数。
func (c *Collector) MetricCount(name string) int {
	n := 0
	for _, req := range c.Metrics() {
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					if m.GetName() == name {
						n++
					}
				}
			}
		}
	}
	return n
}

func mustMarshal(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

func hexEncode(b []byte) string {
	const hexDigits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexDigits[v>>4]
		out[i*2+1] = hexDigits[v&0x0f]
	}
	return string(out)
}

func attrValue(kvs []*commonpb.KeyValue, key string) string {
	for _, kv := range kvs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}
