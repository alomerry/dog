package dog

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// LogEvent 记录一个事件（如 Cache reload、配置变更）。kvs 为成对的
// key/value 追加信息：dog.LogEvent(ctx, "Cache", "reload", "size", "1024")。
//
// 若 ctx 上存在活跃事务则作为该事务的 span event 记录；否则生成一个
// 独立的零耗时标记 span（不影响瀑布流语义），保证事件不丢失且可被
// server 的 Event 查询检索。
func LogEvent(ctx context.Context, eventType, eventName string, kvs ...string) {
	attrs := eventAttrs(eventType, kvs...)
	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.AddEvent(eventName, trace.WithAttributes(attrs...))
		return
	}
	standaloneEvent(ctx, eventName, attrs)
}

// LogError 记录一条错误。若 ctx 上存在活跃事务：写一条 error span event
// 并将事务置为 Error（计入报错大盘）；否则生成独立 error 事件。
func LogError(ctx context.Context, message string, err error) {
	msg := message
	switch {
	case err != nil && message != "":
		msg = message + ": " + err.Error()
	case err != nil:
		msg = err.Error()
	}
	attrs := eventAttrs("Error", "message", msg)
	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.AddEvent("error", trace.WithAttributes(attrs...))
		span.SetStatus(codes.Error, msg)
		return
	}
	standaloneEvent(ctx, "error", attrs)
}

func eventAttrs(eventType string, kvs ...string) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String(AttrEventType, eventType)}
	for i := 0; i+1 < len(kvs); i += 2 {
		attrs = append(attrs, attribute.String(AttrDataPrefix+kvs[i], kvs[i+1]))
	}
	return attrs
}

// standaloneEvent 在无活跃事务时以独立 span 承载事件，保证上报链路复用。
func standaloneEvent(ctx context.Context, name string, attrs []attribute.KeyValue) {
	c := current()
	if c == nil {
		return
	}
	attrs = append(attrs, attribute.Bool(AttrStandaloneEvent, true))
	_, span := c.tracer.Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(attrs...),
	)
	span.AddEvent(name, trace.WithAttributes(attrs...), trace.WithTimestamp(time.Now()))
	span.End()
}
