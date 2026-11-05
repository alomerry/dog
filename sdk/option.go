package dog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// config 汇总 SDK 初始化配置。
type config struct {
	appName        string
	endpoint       string
	env            string
	host           string
	version        string
	bufferDir      string
	bufferMaxBytes int64
	bufferMaxAge   time.Duration
	reportInterval time.Duration
}

// Option 用于定制 SDK 行为。
type Option func(*config)

// WithAppName 设置应用名（必填），对应 OTel resource service.name，
// 也是报错大盘 / Transaction 报表的 app 维度。
func WithAppName(name string) Option {
	return func(c *config) { c.appName = name }
}

// WithEndpoint 设置 dog server 的 OTLP/HTTP 上报地址，如 http://127.0.0.1:8080。
// 默认 http://127.0.0.1:8080。
func WithEndpoint(url string) Option {
	return func(c *config) { c.endpoint = url }
}

// WithEnv 设置部署环境（dev/test/prod），默认 "default"。
func WithEnv(env string) Option {
	return func(c *config) { c.env = env }
}

// WithHost 设置主机名，默认取 HOSTNAME。
func WithHost(host string) Option {
	return func(c *config) { c.host = host }
}

// WithVersion 设置应用版本号，默认空。
func WithVersion(v string) Option {
	return func(c *config) { c.version = v }
}

// WithBufferDir 设置本地缓冲目录，默认 ~/.dog/buffer。
func WithBufferDir(dir string) Option {
	return func(c *config) { c.bufferDir = dir }
}

// WithBufferMaxBytes 设置本地缓冲总大小上限，默认 256MB。
func WithBufferMaxBytes(n int64) Option {
	return func(c *config) { c.bufferMaxBytes = n }
}

// WithBufferMaxAge 设置本地缓冲最长保留天数，默认 3 天。
func WithBufferMaxAge(d time.Duration) Option {
	return func(c *config) { c.bufferMaxAge = d }
}

// WithReportInterval 设置 metrics 采集上报周期，默认 60s（与 server 分钟级聚合对齐）。
func WithReportInterval(d time.Duration) Option {
	return func(c *config) { c.reportInterval = d }
}

func (c *config) validate() error {
	if c.appName == "" {
		return errors.New("dog: app name is required (use dog.WithAppName)")
	}
	return nil
}

func (c *config) withDefaults() *config {
	if c.endpoint == "" {
		c.endpoint = "http://127.0.0.1:8080"
	}
	if c.env == "" {
		c.env = "default"
	}
	if c.host == "" {
		c.host = os.Getenv("HOSTNAME")
	}
	if c.reportInterval <= 0 {
		c.reportInterval = time.Minute
	}
	return c
}

func defaultBufferDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(os.TempDir(), "dog", "buffer")
	}
	return filepath.Join(home, ".dog", "buffer")
}

func (c *config) String() string {
	return fmt.Sprintf("dog.config{app=%s endpoint=%s env=%s}", c.appName, c.endpoint, c.env)
}
