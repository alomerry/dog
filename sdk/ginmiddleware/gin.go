// Package ginmiddleware 提供 dog SDK 的 gin 自动埋点中间件：自动开启根
// 事务（type=URL），捕获 4xx/5xx、c.Errors 与 panic。事务名优先取 gin
// 路由模板（c.FullPath()），避免高基数动态路径。
//
// 推荐注册顺序（本中间件在最外层）：
//
//	r := gin.New()
//	r.Use(ginmiddleware.HTTP(), gin.Recovery())
package ginmiddleware

import (
	"context"
	"fmt"
	"strconv"

	sdk "github.com/alomerry/dog/sdk"
	"github.com/gin-gonic/gin"
)

// HTTP 返回 gin 埋点中间件。
func HTTP() gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, tx := sdk.StartTransaction(c.Request.Context(), "URL", txnName(c))
		c.Request = c.Request.WithContext(ctx)

		defer func() {
			rec := recover()
			if rec != nil {
				sdk.LogError(ctx, "panic", fmt.Errorf("%v", rec))
				tx.SetStatus("panic")
			}
			if len(c.Errors) > 0 {
				sdk.LogError(ctx, "handler error", c.Errors.Last().Err)
			}
			markStatusError(ctx, tx, c.Writer.Status())
			tx.Complete()
			if rec != nil {
				// 未注册 gin.Recovery 时交由上层（net/http）兜底，
				// 保证事务日志完整落盘后再恢复 panic。
				panic(rec)
			}
		}()

		c.Next()
	}
}

func markStatusError(ctx context.Context, tx sdk.Transaction, code int) {
	if code < 400 {
		return
	}
	tx.SetStatus(strconv.Itoa(code))
	sdk.LogEvent(ctx, "Error", "error", "message", fmt.Sprintf("http status %d", code))
}

func txnName(c *gin.Context) string {
	if p := c.FullPath(); p != "" {
		return c.Request.Method + " " + p
	}
	// 未匹配路由归一化：避免 404 探测/扫描器的逐 path 高基数事务名（P2-5）。
	return c.Request.Method + " /unmatched"
}
