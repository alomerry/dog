package server_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	metriccolpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracecolpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/alomerry/dog/internal/agg"
	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/server"
	"github.com/alomerry/dog/internal/store/sqlite"
)

var quietLog = slog.New(slog.NewTextHandler(io.Discard, nil))

// metricQueryResp 是 /api/v1/metrics 的响应（rollup + 可选原始点）。
type metricQueryResp struct {
	Rollup []model.MetricRollupRow `json:"rollup"`
	Points []model.MetricPoint     `json:"points"`
}

func TestIngestAggQueryPipeline(t *testing.T) {
	st, err := sqlite.Open(sqlite.Options{DBPath: filepath.Join(t.TempDir(), "dog.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()

	ts := httptest.NewServer(server.NewHandler(st, quietLog))
	defer ts.Close()

	// 构造数据：3 分钟前的已完成分钟窗口，一次 HTTP 事务（OK + Cache 事件）
	// 与一次 RPC 事务（ERROR），外加 histogram / sum 指标。
	startUS := time.Now().Add(-3 * time.Minute).UnixMicro()
	traceID := "0af7651916cd43dd8448eb211c80319c"
	rootID := "b7ad6b7169203331"
	childID := "b7ad6b7169203332"

	traceReq := &tracecolpb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: kvs(
				"service.name", "demo-web",
				"deployment.environment.name", "dev",
			)},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{
					{
						TraceId:           mustHex(t, traceID),
						SpanId:            mustHex(t, rootID),
						Name:              "GET /api/order",
						Kind:              tracepb.Span_SPAN_KIND_INTERNAL,
						StartTimeUnixNano: uint64(startUS * 1000),
						EndTimeUnixNano:   uint64((startUS + 120_000) * 1000),
						Attributes:        kvs("dog.transaction.type", "URL"),
						Events: []*tracepb.Span_Event{{
							Name:         "hit",
							TimeUnixNano: uint64((startUS + 1000) * 1000),
							Attributes:   kvs("dog.event.type", "Cache", "dog.data.key", "k1"),
						}},
					},
					{
						TraceId:           mustHex(t, traceID),
						SpanId:            mustHex(t, childID),
						ParentSpanId:      mustHex(t, rootID),
						Name:              "user-service",
						Kind:              tracepb.Span_SPAN_KIND_INTERNAL,
						StartTimeUnixNano: uint64((startUS + 10_000) * 1000),
						EndTimeUnixNano:   uint64((startUS + 210_000) * 1000),
						Attributes:        kvs("dog.transaction.type", "RPC"),
						Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "timeout"},
					},
				},
			}},
		}},
	}
	resp := postProto(t, ts, "/v1/traces", traceReq)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("post traces: %d %s", resp.StatusCode, readBody(t, resp))
	}

	metricReq := &metriccolpb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricpb.ResourceMetrics{{
			Resource: &resourcepb.Resource{Attributes: kvs("service.name", "demo-web")},
			ScopeMetrics: []*metricpb.ScopeMetrics{{
				Metrics: []*metricpb.Metric{
					{
						Name: "demo.cost",
						Data: &metricpb.Metric_Histogram{Histogram: &metricpb.Histogram{
							DataPoints: []*metricpb.HistogramDataPoint{{
								TimeUnixNano: uint64(startUS * 1000),
								Count:        3,
								Sum:          proto.Float64(450),
								Min:          proto.Float64(100),
								Max:          proto.Float64(200),
							}},
						}},
					},
					{
						Name: "demo.count",
						Data: &metricpb.Metric_Sum{Sum: &metricpb.Sum{
							DataPoints: []*metricpb.NumberDataPoint{{
								TimeUnixNano: uint64(startUS * 1000),
								Value:        &metricpb.NumberDataPoint_AsInt{AsInt: 7},
							}},
						}},
					},
					{
						// 同分钟两个 AsDouble 点，覆盖 AsDouble 分支与多点累加。
						Name: "demo.amount",
						Data: &metricpb.Metric_Sum{Sum: &metricpb.Sum{
							DataPoints: []*metricpb.NumberDataPoint{
								{
									TimeUnixNano: uint64(startUS * 1000),
									Value:        &metricpb.NumberDataPoint_AsDouble{AsDouble: 7},
								},
								{
									TimeUnixNano: uint64((startUS + 1000) * 1000),
									Value:        &metricpb.NumberDataPoint_AsDouble{AsDouble: 8},
								},
							},
						}},
					},
				},
			}},
		}},
	}
	// 走 JSON 编码路径验证双协议支持。
	jsonBody, err := protojson.Marshal(metricReq)
	if err != nil {
		t.Fatalf("marshal metrics: %v", err)
	}
	resp, err = ts.Client().Post(ts.URL+"/v1/metrics", "application/json", bytes.NewReader(jsonBody))
	if err != nil {
		t.Fatalf("post metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("post metrics: %d %s", resp.StatusCode, readBody(t, resp))
	}

	// --- 聚合前：trace 原始树可查 ---
	var traceResp struct {
		Roots []*struct {
			SpanID   string `json:"spanId"`
			Type     string `json:"type"`
			Name     string `json:"name"`
			Duration int64  `json:"durationUs"`
			Children []*struct {
				SpanID string `json:"spanId"`
				Status int32  `json:"status"`
			} `json:"children"`
			Events []model.SpanEvent `json:"events"`
		} `json:"roots"`
	}
	getJSON(t, ts, "/api/v1/traces/"+traceID, &traceResp)
	if len(traceResp.Roots) != 1 {
		t.Fatalf("roots = %d, want 1", len(traceResp.Roots))
	}
	root := traceResp.Roots[0]
	if root.Name != "GET /api/order" || root.Type != "URL" {
		t.Errorf("root = %s/%s, want URL/GET /api/order", root.Type, root.Name)
	}
	if len(root.Children) != 1 || root.Children[0].SpanID != childID {
		t.Errorf("children = %+v, want child %s", root.Children, childID)
	}
	if len(root.Children) == 1 && root.Children[0].Status != 2 {
		t.Errorf("child status = %d, want 2", root.Children[0].Status)
	}
	if len(root.Events) != 1 || root.Events[0].EventType != "Cache" {
		t.Errorf("root events = %+v, want 1 Cache event", root.Events)
	}

	// --- 聚合 ---
	worker := agg.New(st, nil)
	worker.CatchUp(context.Background())

	// --- Transaction 报表（分钟） ---
	var txnResp struct {
		Rows []model.TxnReportRow `json:"rows"`
	}
	getJSON(t, ts, "/api/v1/transactions?app=demo-web&granularity=min&from="+fmtSec(startUS-60_000_000)+"&to="+fmtSec(startUS+60_000_000), &txnResp)
	if len(txnResp.Rows) != 2 {
		t.Fatalf("txn rows = %d, want 2: %+v", len(txnResp.Rows), txnResp.Rows)
	}
	var urlRow, rpcRow *model.TxnReportRow
	for i := range txnResp.Rows {
		switch txnResp.Rows[i].TxnType {
		case "URL":
			urlRow = &txnResp.Rows[i]
		case "RPC":
			rpcRow = &txnResp.Rows[i]
		}
	}
	if urlRow == nil || rpcRow == nil {
		t.Fatalf("missing URL or RPC row: %+v", txnResp.Rows)
	}
	if urlRow.Count != 1 || urlRow.SumUS != 120_000 {
		t.Errorf("URL row = %+v, want count=1 sumUs=120000", urlRow)
	}
	if rpcRow.Count != 1 || rpcRow.ErrorCount != 1 {
		t.Errorf("RPC row = %+v, want count=1 errorCount=1", rpcRow)
	}

	// 小时粒度
	var hourResp struct {
		Rows []model.TxnReportRow `json:"rows"`
	}
	// 默认窗口冒烟；hour from floor 的确定性守卫见 internal/store/sqlite/query_test.go。
	getJSON(t, ts, "/api/v1/transactions?app=demo-web&granularity=hour", &hourResp)
	if len(hourResp.Rows) != 2 {
		t.Errorf("hour rows = %d, want 2", len(hourResp.Rows))
	}

	// --- 报错大盘 ---
	var errResp struct {
		Total int64                  `json:"total"`
		Rows  []model.ErrorReportRow `json:"rows"`
	}
	getJSON(t, ts, "/api/v1/errors?app=demo-web", &errResp)
	if errResp.Total != 1 || len(errResp.Rows) != 1 {
		t.Fatalf("error rows = %+v, want 1 row / total 1", errResp.Rows)
	}
	row := errResp.Rows[0]
	if row.Category != "span" || row.Type != "RPC" || row.Name != "user-service" || row.Sample != "timeout" {
		t.Errorf("error row = %+v", row)
	}

	// --- Event 查询 ---
	var eventResp struct {
		Events []model.SpanEvent `json:"events"`
	}
	getJSON(t, ts, "/api/v1/events?app=demo-web&type=Cache", &eventResp)
	if len(eventResp.Events) != 1 || eventResp.Events[0].Name != "hit" {
		t.Errorf("events = %+v, want 1 'hit'", eventResp.Events)
	}

	// --- Metric 查询 ---
	var metricResp metricQueryResp
	getJSON(t, ts, "/api/v1/metrics?app=demo-web&name=demo.cost&raw=true", &metricResp)
	if len(metricResp.Rollup) != 1 {
		t.Fatalf("rollup = %+v, want 1 row", metricResp.Rollup)
	}
	r := metricResp.Rollup[0]
	if r.Count != 3 || r.Sum != 450 || r.Min != 100 || r.Max != 200 || r.Avg != 150 {
		t.Errorf("rollup = %+v, want count=3 sum=450 min=100 max=200 avg=150", r)
	}
	if len(metricResp.Points) != 1 {
		t.Errorf("raw points = %d, want 1", len(metricResp.Points))
	}

	// int64 指标的原始值不能丢成 0，且 number point 的 rollup sum 要回退到 value。
	var countResp metricQueryResp
	getJSON(t, ts, "/api/v1/metrics?app=demo-web&name=demo.count&raw=true", &countResp)
	if len(countResp.Points) != 1 || countResp.Points[0].Value != 7 {
		t.Fatalf("count raw points = %+v, want 1 point value=7", countResp.Points)
	}
	if len(countResp.Rollup) != 1 {
		t.Fatalf("count rollup = %+v, want 1 row", countResp.Rollup)
	}
	if c := countResp.Rollup[0]; c.Count != 1 || c.Sum != 7 || c.Avg != 7 || c.Min != 7 || c.Max != 7 {
		t.Errorf("count rollup = %+v, want count=1 sum=7 avg=7 min=7 max=7", c)
	}

	var amountResp metricQueryResp
	getJSON(t, ts, "/api/v1/metrics?app=demo-web&name=demo.amount&raw=true", &amountResp)
	if len(amountResp.Points) != 2 || amountResp.Points[0].Value != 7 || amountResp.Points[1].Value != 8 {
		t.Fatalf("amount raw points = %+v, want 2 points 7/8", amountResp.Points)
	}
	if len(amountResp.Rollup) != 1 {
		t.Fatalf("amount rollup = %+v, want 1 row", amountResp.Rollup)
	}
	if a := amountResp.Rollup[0]; a.Count != 2 || a.Sum != 15 || a.Avg != 7.5 || a.Min != 7 || a.Max != 8 {
		t.Errorf("amount rollup = %+v, want count=2 sum=15 avg=7.5 min=7 max=8", a)
	}
}

func TestTTLCleanup(t *testing.T) {
	st, err := sqlite.Open(sqlite.Options{DBPath: filepath.Join(t.TempDir(), "dog.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()

	old := time.Now().Add(-8 * 24 * time.Hour).UnixMicro()
	fresh := time.Now().UnixMicro()
	if err := st.InsertSpans(context.Background(), []model.Span{
		{TraceID: "t1", SpanID: "s1", AppName: "a", Name: "old", TxnType: "URL", StartUS: old, EndUS: old, DurationUS: 0},
		{TraceID: "t2", SpanID: "s2", AppName: "a", Name: "fresh", TxnType: "URL", StartUS: fresh, EndUS: fresh, DurationUS: 0},
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	ttl := agg.NewTTLWorker(st, 7*24*time.Hour, 90*24*time.Hour, nil)
	if err := ttl.RunOnce(context.Background()); err != nil {
		t.Fatalf("ttl: %v", err)
	}

	oldSpans, err := st.Trace(context.Background(), "t1")
	if err != nil {
		t.Fatalf("trace: %v", err)
	}
	freshSpans, err := st.Trace(context.Background(), "t2")
	if err != nil {
		t.Fatalf("trace: %v", err)
	}
	if len(oldSpans) != 0 {
		t.Errorf("old span not deleted")
	}
	if len(freshSpans) != 1 {
		t.Errorf("fresh span deleted unexpectedly")
	}
}

// --- helpers ---

func kvs(kv ...string) []*commonpb.KeyValue {
	out := make([]*commonpb.KeyValue, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		out = append(out, &commonpb.KeyValue{
			Key:   kv[i],
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: kv[i+1]}},
		})
	}
	return out
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex %s: %v", s, err)
	}
	return b
}

func postProto(t *testing.T, ts *httptest.Server, path string, msg proto.Message) *http.Response {
	t.Helper()
	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := ts.Client().Post(ts.URL+path, "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post %s: %v", path, err)
	}
	return resp
}

func getJSON(t *testing.T, ts *httptest.Server, path string, out any) {
	t.Helper()
	resp, err := ts.Client().Get(ts.URL + path)
	if err != nil {
		t.Fatalf("get %s: %v", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get %s: %d %s", path, resp.StatusCode, readBody(t, resp))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return string(b)
}

func fmtSec(us int64) string {
	return strconv.FormatInt(us/1_000_000, 10)
}
