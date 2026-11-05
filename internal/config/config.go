// Package config 定义 dog server 配置（环境变量驱动，均有默认值）。
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config 是 server 运行配置。
type Config struct {
	// Addr HTTP 监听地址（OTLP 接收与查询 API 共用）。
	Addr string
	// DBPath SQLite 文件路径。
	DBPath string
	// RawTTL 原始数据（spans/事件/指标点）保留时长。
	RawTTL time.Duration
	// TTLInterval TTL 清理周期。
	TTLInterval time.Duration
	// AggInterval 聚合轮询周期（对齐分钟边界由游标机制保证，不依赖本值精度）。
	AggInterval time.Duration
	// ReportTTL 分钟粒度报表（txn_report_min/error_report_min）保留时长；
	// 小时报表长期保留。
	ReportTTL time.Duration
}

// FromEnv 从环境变量读取配置。
//
//	DOG_ADDR          默认 :8080
//	DOG_DB            默认 ./data/dog.db
//	DOG_RAW_TTL       默认 168h（7 天）
//	DOG_TTL_INTERVAL  默认 1h
//	DOG_AGG_INTERVAL  默认 1m
//	DOG_REPORT_TTL    默认 2160h（90 天），仅作用于分钟粒度报表
//
// 全部 duration 类配置非法（解析失败）或 <=0 时回退默认值：
// interval <=0 会使 time.NewTicker panic，统一在配置层兜底（P1-4）。
func FromEnv() Config {
	return Config{
		Addr:        envString("DOG_ADDR", ":8080"),
		DBPath:      envString("DOG_DB", "./data/dog.db"),
		RawTTL:      envDuration("DOG_RAW_TTL", 7*24*time.Hour),
		TTLInterval: envDuration("DOG_TTL_INTERVAL", time.Hour),
		AggInterval: envDuration("DOG_AGG_INTERVAL", time.Minute),
		ReportTTL:   envDuration("DOG_REPORT_TTL", 90*24*time.Hour),
	}
}

func envString(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	if d, err := time.ParseDuration(v); err == nil && d > 0 {
		return d
	}
	// 允许纯秒数写法。
	if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return def
}

func (c Config) String() string {
	return fmt.Sprintf("dog.config{addr=%s db=%s rawTTL=%s}", c.Addr, c.DBPath, c.RawTTL)
}
