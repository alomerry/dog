// Package ingest 实现 OTLP/HTTP 接收端点：
//
//	POST /v1/traces  → ExportTraceServiceRequest → []model.Span（含事件）
//	POST /v1/metrics → ExportMetricsServiceRequest → []model.MetricPoint
//
// 同时支持 protobuf（application/x-protobuf）与 JSON（application/json）
// 两种编码；响应为对应的 Export*ServiceResponse。
//
// 归一化约定（与 SDK 的属性约定一致）：
//   - service.name                → app
//   - dog.transaction.type        → txn_type（缺失时按 span kind 推断）
//   - span event 的 dog.event.type → event_type（默认 Event）
package ingest

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"

	metriccolpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracecolpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store"
)

// SDK 约定属性键（与 github.com/alomerry/dog/sdk 对齐）。
const (
	AttrTransactionType = "dog.transaction.type"
	AttrEventType       = "dog.event.type"
)

const maxBodyBytes = 32 << 20 // 32MB，防御超大请求

// Handler 是 OTLP 接收端处理器。
type Handler struct {
	ingest store.IngestStore
	log    *slog.Logger
}

// New 创建接收端处理器。
func New(ingest store.IngestStore, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{ingest: ingest, log: log}
}

// Register 将 OTLP 端点注册到 mux。
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/traces", h.handleTraces)
	mux.HandleFunc("POST /v1/metrics", h.handleMetrics)
}

// readBody 读取并限长请求体：超限返回 413（HTTP 语义，P3-3），
// 其他读取错误返回 400。
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.ContentLength > maxBodyBytes {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return nil, false
		}
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return nil, false
	}
	return body, true
}

func isJSON(r *http.Request) bool {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mt == "application/json"
}

func (h *Handler) handleTraces(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	req := &tracecolpb.ExportTraceServiceRequest{}
	if err := unmarshalRequest(isJSON(r), body, req); err != nil {
		http.Error(w, "decode ExportTraceServiceRequest: "+err.Error(), http.StatusBadRequest)
		return
	}
	spans := tracesToSpans(req)
	if err := h.ingest.InsertSpans(r.Context(), spans); err != nil {
		h.log.Error("insert spans failed", slog.Int("count", len(spans)), slog.Any("err", err))
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	writeResponse(w, isJSON(r), &tracecolpb.ExportTraceServiceResponse{})
}

func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	req := &metriccolpb.ExportMetricsServiceRequest{}
	if err := unmarshalRequest(isJSON(r), body, req); err != nil {
		http.Error(w, "decode ExportMetricsServiceRequest: "+err.Error(), http.StatusBadRequest)
		return
	}
	points := metricsToPoints(req)
	if err := h.ingest.InsertMetricPoints(r.Context(), points); err != nil {
		h.log.Error("insert metrics failed", slog.Int("count", len(points)), slog.Any("err", err))
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	writeResponse(w, isJSON(r), &metriccolpb.ExportMetricsServiceResponse{})
}

func unmarshalRequest(jsonEncode bool, body []byte, msg proto.Message) error {
	if jsonEncode {
		return protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(body, msg)
	}
	return proto.Unmarshal(body, msg)
}

func writeResponse(w http.ResponseWriter, jsonEncode bool, msg proto.Message) {
	var (
		data []byte
		err  error
	)
	if jsonEncode {
		w.Header().Set("Content-Type", "application/json")
		data, err = protojson.Marshal(msg)
	} else {
		w.Header().Set("Content-Type", "application/x-protobuf")
		data, err = proto.Marshal(msg)
	}
	if err != nil {
		http.Error(w, "marshal response: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// tracesToSpans 将 OTLP traces 请求规范化为 model.Span（含事件）。
func tracesToSpans(req *tracecolpb.ExportTraceServiceRequest) []model.Span {
	var out []model.Span
	for _, rs := range req.GetResourceSpans() {
		app, env, host := resourceInfo(rs.GetResource())
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				attrs := attrsToJSON(s.GetAttributes())
				sp := model.Span{
					TraceID:      hex.EncodeToString(s.GetTraceId()),
					SpanID:       hex.EncodeToString(s.GetSpanId()),
					ParentSpanID: hex.EncodeToString(s.GetParentSpanId()),
					AppName:      app,
					Env:          env,
					Host:         host,
					Kind:         int32(s.GetKind()),
					Name:         s.GetName(),
					TxnType:      attrString(s.GetAttributes(), AttrTransactionType, kindDefaultType(s.GetKind())),
					Status:       int32(s.GetStatus().GetCode()),
					StatusMsg:    s.GetStatus().GetMessage(),
					StartUS:      nanoToUS(s.GetStartTimeUnixNano()),
					EndUS:        nanoToUS(s.GetEndTimeUnixNano()),
					Attrs:        attrs,
				}
				sp.DurationUS = sp.EndUS - sp.StartUS
				if sp.DurationUS < 0 {
					sp.DurationUS = 0
				}
				for _, ev := range s.GetEvents() {
					sp.Events = append(sp.Events, model.SpanEvent{
						TraceID:   sp.TraceID,
						SpanID:    sp.SpanID,
						AppName:   app,
						TSUS:      nanoToUS(ev.GetTimeUnixNano()),
						Name:      ev.GetName(),
						EventType: attrString(ev.GetAttributes(), AttrEventType, "Event"),
						Attrs:     attrsToJSON(ev.GetAttributes()),
					})
				}
				out = append(out, sp)
			}
		}
	}
	return out
}

// metricsToPoints 将 OTLP metrics 请求规范化为 model.MetricPoint。
func metricsToPoints(req *metriccolpb.ExportMetricsServiceRequest) []model.MetricPoint {
	var out []model.MetricPoint
	for _, rm := range req.GetResourceMetrics() {
		app, _, _ := resourceInfo(rm.GetResource())
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				if g := m.GetGauge(); g != nil {
					for _, dp := range g.GetDataPoints() {
						p := numberPoint(app, m.GetName(), "gauge", dp)
						if !p.HasValue {
							continue // 畸形上报（无值 oneof）不落库、不计数
						}
						out = append(out, p)
					}
				}
				if sum := m.GetSum(); sum != nil {
					for _, dp := range sum.GetDataPoints() {
						p := numberPoint(app, m.GetName(), "sum", dp)
						if !p.HasValue {
							continue
						}
						out = append(out, p)
					}
				}
				if hist := m.GetHistogram(); hist != nil {
					for _, dp := range hist.GetDataPoints() {
						p := model.MetricPoint{
							AppName:  app,
							Name:     m.GetName(),
							Kind:     "histogram",
							TSUS:     nanoToUS(dp.GetTimeUnixNano()),
							Count:    int64(dp.GetCount()),
							HasCount: true,
							Sum:      dp.GetSum(),
							Attrs:    attrsToJSON(dp.GetAttributes()),
						}
						if dp.Min != nil {
							p.Min, p.HasMin = dp.GetMin(), true
						}
						if dp.Max != nil {
							p.Max, p.HasMax = dp.GetMax(), true
						}
						out = append(out, p)
					}
				}
			}
		}
	}
	return out
}

func numberPoint(app, name, kind string, dp *metricpb.NumberDataPoint) model.MetricPoint {
	p := model.MetricPoint{
		AppName: app,
		Name:    name,
		Kind:    kind,
		TSUS:    nanoToUS(dp.GetTimeUnixNano()),
		Attrs:   attrsToJSON(dp.GetAttributes()),
	}
	// 按 oneof 取值：Int64 计数器（如 SDK LogMetricForCount）走 AsInt，
	// 双精度计数器走 AsDouble；两者都缺失时标记为无值，由调用方丢弃。
	switch v := dp.GetValue().(type) {
	case *metricpb.NumberDataPoint_AsInt:
		p.Value, p.HasValue = float64(v.AsInt), true
	case *metricpb.NumberDataPoint_AsDouble:
		p.Value, p.HasValue = v.AsDouble, true
	}
	return p
}

// resourceInfo 提取 app/env/host。
func resourceInfo(res *resourcepb.Resource) (app, env, host string) {
	app = attrString(res.GetAttributes(), "service.name", "unknown")
	env = attrString(res.GetAttributes(), "deployment.environment.name", "")
	if env == "" {
		env = attrString(res.GetAttributes(), "deployment.environment", "")
	}
	host = attrString(res.GetAttributes(), "host.name", "")
	return app, env, host
}

// kindDefaultType 普通OTel span（无 dog.transaction.type 属性）的 type 推断。
func kindDefaultType(kind tracepb.Span_SpanKind) string {
	switch kind {
	case tracepb.Span_SPAN_KIND_SERVER:
		return "Server"
	case tracepb.Span_SPAN_KIND_CLIENT:
		return "Client"
	case tracepb.Span_SPAN_KIND_PRODUCER:
		return "Producer"
	case tracepb.Span_SPAN_KIND_CONSUMER:
		return "Consumer"
	default:
		return "Internal"
	}
}

func attrString(kvs []*commonpb.KeyValue, key, def string) string {
	for _, kv := range kvs {
		if kv.GetKey() == key {
			if v := kv.GetValue(); v != nil {
				if s := v.GetStringValue(); s != "" {
					return s
				}
			}
		}
	}
	return def
}

// attrsToJSON 将 OTLP KeyValue 列表序列化为 JSON object 字符串。
// 标量类型直接编码，复杂类型降级为其调试字符串。
func attrsToJSON(kvs []*commonpb.KeyValue) string {
	if len(kvs) == 0 {
		return "{}"
	}
	m := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		v := kv.GetValue()
		if v == nil {
			continue
		}
		switch vv := v.GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			m[kv.GetKey()] = vv.StringValue
		case *commonpb.AnyValue_BoolValue:
			m[kv.GetKey()] = vv.BoolValue
		case *commonpb.AnyValue_IntValue:
			m[kv.GetKey()] = vv.IntValue
		case *commonpb.AnyValue_DoubleValue:
			m[kv.GetKey()] = vv.DoubleValue
		case *commonpb.AnyValue_BytesValue:
			m[kv.GetKey()] = hex.EncodeToString(vv.BytesValue)
		default:
			m[kv.GetKey()] = v.String()
		}
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func nanoToUS(n uint64) int64 {
	return int64(n / 1000)
}
