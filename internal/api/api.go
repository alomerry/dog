// Package api 实现查询 REST JSON API（/api/v1/*）。
//
//	GET /api/v1/apps                     应用列表
//	GET /api/v1/transactions             Transaction 报表（min/hour 粒度）
//	GET /api/v1/transactions/names       app 下的 type/name 组合
//	GET /api/v1/errors                   报错大盘
//	GET /api/v1/traces/{traceId}         调用树（瀑布流 + LogView 事件）
//	GET /api/v1/events                   Event 查询
//	GET /api/v1/metrics                  Metric 查询（分钟 rollup + 原始点）
//
// 时间参数 from/to 为 RFC3339 或 Unix 秒，缺省 from=now-1h、to=now。
package api

import (
	"cmp"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/alomerry/dog/internal/model"
	"github.com/alomerry/dog/internal/store"
)

// Handler 是查询 API 处理器。
type Handler struct {
	q   store.QueryStore
	log *slog.Logger
}

// New 创建查询 API 处理器。
func New(q store.QueryStore, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{q: q, log: log}
}

// Register 将 API 路由注册到 mux。
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/apps", h.listApps)
	mux.HandleFunc("GET /api/v1/transactions", h.txnReport)
	mux.HandleFunc("GET /api/v1/transactions/names", h.txnNames)
	mux.HandleFunc("GET /api/v1/errors", h.errorReport)
	mux.HandleFunc("GET /api/v1/traces/{traceId}", h.trace)
	mux.HandleFunc("GET /api/v1/events", h.listEvents)
	mux.HandleFunc("GET /api/v1/metrics", h.metrics)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// fail 统一处理查询侧 500：对外只回固定文案，详细错误进服务端日志，
// 避免 SQLite/路径/schema 细节外泄（P2-9）。
func (h *Handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	h.log.Error("query api error",
		slog.String("path", r.URL.Path),
		slog.String("query", r.URL.RawQuery),
		slog.Any("err", err))
	writeErr(w, http.StatusInternalServerError, "internal error")
}

// maxQueryRange 是查询窗口上限：无鉴权接口限制内存/扫描放大面（P2-7）。
const maxQueryRange = 7 * 24 * time.Hour

// parseRange 解析 from/to 时间参数（RFC3339 或 Unix 秒），返回 Unix 微秒。
// 缺省 from=now-1h、to=now；窗口跨度超过 7 天返回错误。
func parseRange(r *http.Request) (fromUS, toUS int64, err error) {
	now := time.Now()
	to := timeTrunc(now)
	from := to.Add(-time.Hour)
	if v := r.URL.Query().Get("from"); v != "" {
		if from, err = parseTimeParam(v); err != nil {
			return 0, 0, fmt.Errorf("invalid from: %w", err)
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if to, err = parseTimeParam(v); err != nil {
			return 0, 0, fmt.Errorf("invalid to: %w", err)
		}
	}
	if !from.Before(to) {
		return 0, 0, fmt.Errorf("from must be before to")
	}
	if to.Sub(from) > maxQueryRange {
		return 0, 0, fmt.Errorf("time range too large (max 7d)")
	}
	return from.UnixMicro(), to.UnixMicro(), nil
}

func parseTimeParam(v string) (time.Time, error) {
	if sec, err := strconv.ParseInt(v, 10, 64); err == nil {
		return time.Unix(sec, 0), nil
	}
	return time.Parse(time.RFC3339, v)
}

func timeTrunc(t time.Time) time.Time { return t.Truncate(time.Second) }

// eventLimitParam 解析 limit 参数：缺省/非法/<=0 回退默认 100，
// 上限 clamp 到 1000（与 OpenAPI maximum 对齐，P3-10）。
func eventLimitParam(v string) int {
	const def, max = 100, 1000
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	if n > max {
		return max
	}
	return n
}

// granularityParam 读取并校验 granularity 参数（默认 min）。
func granularityParam(w http.ResponseWriter, r *http.Request) (string, bool) {
	g := r.URL.Query().Get("granularity")
	if g == "" {
		g = "min"
	}
	if g != "min" && g != "hour" {
		writeErr(w, http.StatusBadRequest, "granularity must be min or hour")
		return "", false
	}
	return g, true
}

func (h *Handler) listApps(w http.ResponseWriter, r *http.Request) {
	apps, err := h.q.ListApps(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"apps": apps})
}

func (h *Handler) txnReport(w http.ResponseWriter, r *http.Request) {
	fromUS, toUS, err := parseRange(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	q := r.URL.Query()
	g, ok := granularityParam(w, r)
	if !ok {
		return
	}
	rows, err := h.q.TxnReport(r.Context(), model.ReportQuery{
		App:         q.Get("app"),
		Type:        q.Get("type"),
		Name:        q.Get("name"),
		Granularity: g,
		FromUS:      fromUS,
		ToUS:        toUS,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"granularity": g,
		"from":        fromUS / 1e6,
		"to":          toUS / 1e6,
		"rows":        rows,
	})
}

func (h *Handler) txnNames(w http.ResponseWriter, r *http.Request) {
	app := r.URL.Query().Get("app")
	if app == "" {
		writeErr(w, http.StatusBadRequest, "app is required")
		return
	}
	names, err := h.q.ListTxnNames(r.Context(), app)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"app": app, "names": names})
}

func (h *Handler) errorReport(w http.ResponseWriter, r *http.Request) {
	fromUS, toUS, err := parseRange(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	q := r.URL.Query()
	g, ok := granularityParam(w, r)
	if !ok {
		return
	}
	rows, err := h.q.ErrorReport(r.Context(), model.ReportQuery{
		App:         q.Get("app"),
		Type:        q.Get("type"),
		Name:        q.Get("name"),
		Granularity: g,
		FromUS:      fromUS,
		ToUS:        toUS,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	var total int64
	for _, row := range rows {
		total += row.Count
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"granularity": g,
		"from":        fromUS / 1e6,
		"to":          toUS / 1e6,
		"total":       total,
		"rows":        rows,
	})
}

// traceNode 是瀑布流调用树节点。
type traceNode struct {
	SpanID       string            `json:"spanId"`
	ParentSpanID string            `json:"parentSpanId,omitempty"`
	App          string            `json:"app"`
	Env          string            `json:"env,omitempty"`
	Host         string            `json:"host,omitempty"`
	Type         string            `json:"type"`
	Name         string            `json:"name"`
	Kind         int32             `json:"kind"`
	Status       int32             `json:"status"`
	StatusMsg    string            `json:"statusMsg,omitempty"`
	StartTime    string            `json:"startTime"`
	StartUS      int64             `json:"startUs"`
	DurationUS   int64             `json:"durationUs"`
	Attrs        string            `json:"attrs,omitempty"`
	Events       []model.SpanEvent `json:"events,omitempty"`
	Children     []*traceNode      `json:"children"`
}

func (h *Handler) trace(w http.ResponseWriter, r *http.Request) {
	traceID := r.PathValue("traceId")
	if traceID == "" {
		writeErr(w, http.StatusBadRequest, "traceId is required")
		return
	}
	spans, err := h.q.Trace(r.Context(), traceID)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if len(spans) == 0 {
		writeErr(w, http.StatusNotFound, "trace not found")
		return
	}
	tree := buildTraceTree(spans)
	// 空结果统一输出 []（与 OpenAPI array 声明一致，P3-9）。
	if tree.orphans == nil {
		tree.orphans = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"traceId":   traceID,
		"spanCount": len(spans),
		"roots":     tree.roots,
		"orphans":   tree.orphans,
	})
}

type traceTree struct {
	roots   []*traceNode
	orphans []string // parent 缺失的 span id
}

// buildTraceTree 依据 parent 关系构造调用树；孤儿（parent 不在集合中）
// 与根节点一并置于 roots，并在 orphans 里标注。
// 已知边界（P3-19，记录在案不做环检测）：parent 成环的异常 span
// 彼此挂接、不可达 roots，等效于被丢弃展示。
func buildTraceTree(spans []model.Span) traceTree {
	nodes := make([]*traceNode, len(spans))
	byID := map[string]*traceNode{}
	for i, sp := range spans {
		nodes[i] = &traceNode{
			SpanID:       sp.SpanID,
			ParentSpanID: sp.ParentSpanID,
			App:          sp.AppName,
			Env:          sp.Env,
			Host:         sp.Host,
			Type:         sp.TxnType,
			Name:         sp.Name,
			Kind:         sp.Kind,
			Status:       sp.Status,
			StatusMsg:    sp.StatusMsg,
			StartTime:    time.UnixMicro(sp.StartUS).UTC().Format(time.RFC3339Nano),
			StartUS:      sp.StartUS,
			DurationUS:   sp.DurationUS,
			Attrs:        sp.Attrs,
			Events:       sp.Events,
			Children:     []*traceNode{},
		}
		byID[sp.SpanID] = nodes[i]
	}
	var tree traceTree
	for _, n := range nodes {
		if p, ok := byID[n.ParentSpanID]; ok && n.ParentSpanID != "" {
			p.Children = append(p.Children, n)
		} else {
			tree.roots = append(tree.roots, n)
			if n.ParentSpanID != "" {
				tree.orphans = append(tree.orphans, n.SpanID)
			}
		}
	}
	// 同层按开始时间排序，瀑布流按时间呈现。
	sortNodes(tree.roots)
	return tree
}

func sortNodes(nodes []*traceNode) {
	slices.SortFunc(nodes, func(a, b *traceNode) int { return cmp.Compare(a.StartUS, b.StartUS) })
	for _, n := range nodes {
		sortNodes(n.Children)
	}
}

func (h *Handler) listEvents(w http.ResponseWriter, r *http.Request) {
	fromUS, toUS, err := parseRange(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	q := r.URL.Query()
	events, err := h.q.ListEvents(r.Context(), model.EventQuery{
		App:    q.Get("app"),
		Type:   q.Get("type"),
		Name:   q.Get("name"),
		FromUS: fromUS,
		ToUS:   toUS,
		Limit:  eventLimitParam(q.Get("limit")),
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (h *Handler) metrics(w http.ResponseWriter, r *http.Request) {
	fromUS, toUS, err := parseRange(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	q := r.URL.Query()
	app, name := q.Get("app"), q.Get("name")
	if app == "" || name == "" {
		writeErr(w, http.StatusBadRequest, "app and name are required")
		return
	}
	mq := model.MetricQuery{App: app, Name: name, FromUS: fromUS, ToUS: toUS}
	rollup, err := h.q.MetricRollup(r.Context(), mq)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	resp := map[string]any{"rollup": rollup}
	if strings.EqualFold(q.Get("raw"), "true") {
		points, err := h.q.ListMetrics(r.Context(), mq)
		if err != nil {
			h.fail(w, r, err)
			return
		}
		resp["points"] = points
	}
	writeJSON(w, http.StatusOK, resp)
}
