package dog

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Transaction 对齐 cat-go 的事务门面：一次可观测的处理过程（HTTP 请求、
// 一次任务、一段业务逻辑）。底层包装 OTel span，type/name 通过约定属性
// 传递给 server 做聚合归类。
type Transaction interface {
	// AddData 记录事务上的业务数据（如 orderNo、uid）。
	AddData(key, value string)
	// SetStatus 设置事务状态："" 或 StatusSuccess("0") 表示成功，
	// 其他值视为错误并计入报错大盘。
	SetStatus(status string)
	// SetDuration 显式指定事务耗时（用于异步任务、耗时非墙钟时间等场景），
	// 覆盖自动计算值，须在 Complete 前调用。
	SetDuration(d time.Duration)
	// Complete 结束事务，等价于 cat-go 的 Complete()。重复调用安全。
	Complete()
}

// StartTransaction 开启一个事务并挂载到返回的 ctx 上：
//
//	ctx, tx := dog.StartTransaction(ctx, "Cache", "get-user")
//	defer tx.Complete()
//
// 未调用 Init 时返回 no-op 事务，业务代码可安全无感使用。
func StartTransaction(ctx context.Context, ttype, name string) (context.Context, Transaction) {
	c := current()
	if c == nil {
		return ctx, noopTransaction{}
	}
	_, span := c.tracer.Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(attribute.String(AttrTransactionType, ttype)),
	)
	return trace.ContextWithSpan(ctx, span), &transaction{span: span, start: time.Now()}
}

type transaction struct {
	span      trace.Span
	start     time.Time
	duration  time.Duration
	hasDur    bool
	completed atomic.Bool // 并发 Complete 安全（P3-7）
}

func (t *transaction) AddData(key, value string) {
	if t == nil || t.span == nil {
		return
	}
	t.span.SetAttributes(attribute.String(AttrDataPrefix+key, value))
}

func (t *transaction) SetStatus(status string) {
	if t == nil || t.span == nil {
		return
	}
	if status == "" || status == StatusSuccess {
		t.span.SetStatus(codes.Ok, "")
		return
	}
	t.span.SetAttributes(attribute.String(AttrTxnStatus, status))
	t.span.SetStatus(codes.Error, status)
}

func (t *transaction) SetDuration(d time.Duration) {
	if t == nil {
		return
	}
	t.duration = d
	t.hasDur = true
}

func (t *transaction) Complete() {
	if t == nil || t.span == nil {
		return
	}
	if !t.completed.CompareAndSwap(false, true) {
		return
	}
	if t.hasDur {
		t.span.End(trace.WithTimestamp(t.start.Add(t.duration)))
		return
	}
	t.span.End()
}

// noopTransaction 供未初始化时使用，保证零配置可用。
type noopTransaction struct{}

func (noopTransaction) AddData(string, string)    {}
func (noopTransaction) SetStatus(string)          {}
func (noopTransaction) SetDuration(time.Duration) {}
func (noopTransaction) Complete()                 {}
