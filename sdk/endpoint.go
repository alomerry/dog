package dog

import (
	"fmt"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
)

// endpointParts 解析用户配置的完整 endpoint URL（如 http://dog:8080/prefix）。
// 返回 host、路径前缀与是否为明文 http。
func endpointParts(cfg *config) (host, prefix string, insecure bool, err error) {
	u, uerr := url.Parse(cfg.endpoint)
	if uerr != nil || u.Host == "" {
		return "", "", false, fmt.Errorf("dog: invalid endpoint %q", cfg.endpoint)
	}
	return u.Host, strings.TrimSuffix(u.Path, "/"), u.Scheme == "http", nil
}

// signalPath 计算最终请求路径：保留用户 URL 中的前缀路径并拼接信号路径。
func signalPath(prefix, signal string) string {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return signal
	}
	return prefix + signal
}

// traceEndpointOptions 构造 trace exporter 的地址选项（host + /v1/traces）。
func traceEndpointOptions(cfg *config) ([]otlptracehttp.Option, error) {
	host, prefix, insecure, err := endpointParts(cfg)
	if err != nil {
		return nil, err
	}
	opts := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(host),
		otlptracehttp.WithURLPath(signalPath(prefix, "/v1/traces")),
	}
	if insecure {
		opts = append(opts, otlptracehttp.WithInsecure())
	}
	return opts, nil
}

// metricEndpointOptions 构造 metric exporter 的地址选项（host + /v1/metrics）。
func metricEndpointOptions(cfg *config) ([]otlpmetrichttp.Option, error) {
	host, prefix, insecure, err := endpointParts(cfg)
	if err != nil {
		return nil, err
	}
	opts := []otlpmetrichttp.Option{
		otlpmetrichttp.WithEndpoint(host),
		otlpmetrichttp.WithURLPath(signalPath(prefix, "/v1/metrics")),
	}
	if insecure {
		opts = append(opts, otlpmetrichttp.WithInsecure())
	}
	return opts, nil
}
