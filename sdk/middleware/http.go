// Package middleware 提供 dog SDK 的 net/http 自动埋点中间件：
// 自动开启根事务（type=URL），捕获 4xx/5xx 与 panic，并透传 W3C traceparent
// 实现跨进程链路串联。
package middleware

import (
	"context"
	"fmt"
	"net/http"
	"strconv"

	sdk "github.com/alomerry/dog/sdk"
	"go.opentelemetry.io/otel/propagation"
)

// respWriter 记录响应状态码，便于事务标记错误。
type respWriter struct {
	http.ResponseWriter
	code  int
	wrote bool
}

func (w *respWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.wrote = true
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *respWriter) Write(b []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// Flush 实现 http.Flusher（若底层支持），保证 SSE/流式响应可用。
func (w *respWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// HTTP 返回标准库 net/http 埋点中间件：
//
//	mux := http.NewServeMux()
//	mux.Handle("/api/", handler)
//	http.ListenAndServe(":8080", middleware.HTTP(mux))
//
// 事务名取 ServeMux 路由模板（Go 1.23+ r.Pattern），无模板时退化为原始路径。
// panic 时记录错误并返回 500（不再向上抛出，等价内置 recovery）。
func HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, tx := sdk.StartTransaction(ctx, "URL", txnName(r))
		rw := &respWriter{ResponseWriter: w, code: http.StatusOK}

		defer func() {
			if rec := recover(); rec != nil {
				sdk.LogError(ctx, "panic", fmt.Errorf("%v", rec))
				tx.SetStatus("panic")
				if !rw.wrote {
					http.Error(rw, "internal server error", http.StatusInternalServerError)
				}
			}
			markStatusError(ctx, tx, rw.code)
			tx.Complete()
		}()

		next.ServeHTTP(rw, r.WithContext(ctx))
	})
}

func markStatusError(ctx context.Context, tx sdk.Transaction, code int) {
	if code < 400 {
		return
	}
	tx.SetStatus(strconv.Itoa(code))
	sdk.LogEvent(ctx, "Error", "error", "message", fmt.Sprintf("http status %d", code))
}

func txnName(r *http.Request) string {
	if r.Pattern != "" {
		return r.Method + " " + r.Pattern
	}
	// 未匹配路由归一化：避免 404 探测/扫描器的逐 path 高基数事务名
	// 进入长期保留的报表（P2-5）。
	return r.Method + " /unmatched"
}
