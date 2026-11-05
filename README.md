# dog

轻量版 APM（灵感来自大众点评 CAT）：Go 实现的**单体 server + 纯 Go SDK**。
覆盖报错大盘、Transaction 瀑布流耗时、LogView 全链路追踪、Event、Metric 五大能力。
v1 不做前端页面，提供 REST JSON API + OpenAPI 文档；独立部署（docker / k8s）。

## 架构与数据流

```
业务应用 ── dog SDK（OTel Go 内核 + cat-go 手感门面）
             │  显式 ctx 传播（W3C traceparent）
             │  OTLP/HTTP(protobuf) 上报；服务不可达 → 本地文件缓冲补传（容量/天数上限）
             ▼
dog server（单体单进程，单端口 :8080）
  ├─ ingest   POST /v1/traces /v1/metrics ── 解码+规范化 ──► Store 接口
  ├─ Store    SQLite(WAL, modernc.org/sqlite 纯 Go)
  │             原始表 spans / span_events / metrics        （TTL 默认 7 天滚动清理）
  │             报表   txn_report_min/hour                  （长期保留）
  │                   error_report_min/hour
  ├─ agg      分钟级预聚合 worker（游标驱动，崩溃自动补齐）
  │             错误大盘：error span(status=ERROR) + error 事件
  │             Transaction 报表：count/error/avg/min/max/耗时分布桶(→p95/p99)
  ├─ ttl      原始数据 TTL 清理（报表不受影响）
  └─ api      REST JSON 查询 /api/v1/*（详见 docs/openapi.yaml）
```

**仓库结构（单仓双 module）**

```
cmd/dog/          server 入口
internal/         server 实现：config / model / store(接口) / store/sqlite(实现)
                  ingest(OTLP 接收) / agg(聚合+TTL) / api(查询) / server(组装)
docs/             内嵌 OpenAPI 文档（运行时 GET /openapi.yaml）
sdk/              独立 go.mod：github.com/alomerry/dog/sdk（可独立打 tag）
examples/demo/    e2e 演示应用（gin + dog SDK）
deploy/helm/      Helm chart（PVC 持久化）
```

## 快速上手

### 1. 本地起 server

```bash
go build -o dog ./cmd/dog
DOG_DB=./data/dog.db ./dog            # 默认监听 :8080
```

### 2. 跑 e2e demo（examples/demo）

```bash
# 终端 1
./dog
# 终端 2
cd examples/demo && go run .
# demo 自动产生背景流量；稍等 1~2 分钟（完成一个分钟聚合窗口）后验证：
curl http://127.0.0.1:8080/api/v1/apps
curl "http://127.0.0.1:8080/api/v1/transactions?app=demo-web"
curl "http://127.0.0.1:8080/api/v1/errors?app=demo-web"
curl "http://127.0.0.1:8080/api/v1/events?app=demo-web&type=Error&limit=10"
curl "http://127.0.0.1:8080/api/v1/metrics?app=demo-web&name=demo.cost"
# 瀑布流/LogView：用 transactions 无从拿 traceId，可直接 curl events 里的 traceId：
curl "http://127.0.0.1:8080/api/v1/traces/<traceId>"
```

demo 内置接口（自动埋点）：`/api/hello`（成功+子事务+事件）、`/api/fail`（500）、
`/api/panic`（panic 捕获）、`/api/slow`（慢请求）；另每 2s 上报 `demo.qps` /
`demo.cost` / `demo.amount` 指标与独立 LogEvent/LogError。

### 3. 业务接入 SDK

```bash
go get github.com/alomerry/dog/sdk
```

```go
package main

import (
    "context"
    sdk "github.com/alomerry/dog/sdk"
    "github.com/alomerry/dog/sdk/ginmiddleware"   // 或 sdk/middleware（net/http）
    "github.com/gin-gonic/gin"
)

func main() {
    _ = sdk.Init(
        sdk.WithAppName("order-service"),
        sdk.WithEndpoint("http://dog:8080"),
        sdk.WithEnv("prod"),
    )
    defer func() { _ = sdk.Shutdown(context.Background()) }()

    ctx, tx := sdk.StartTransaction(context.Background(), "Job", "daily-report")
    defer tx.Complete()
    tx.AddData("date", "2026-11-06")
    sdk.LogEvent(ctx, "Cache", "hit", "key", "k1")
    sdk.LogError(ctx, "下游失败", err)
    sdk.LogMetricForCount(ctx, "job.run")
    sdk.LogMetricForDuration(ctx, "job.cost", 120*time.Millisecond)
    sdk.LogMetricForSum(ctx, "job.amount", 9.9)
}
```

HTTP 埋点（自动根事务、4xx/5xx 与 panic 记录、traceparent 透传）：

```go
// gin
r.Use(ginmiddleware.HTTP(), gin.Recovery())

// net/http
http.ListenAndServe(":8080", middleware.HTTP(mux))
```

## API 概览

完整定义见 [`docs/openapi.yaml`](docs/openapi.yaml)（server 启动后亦可 `GET /openapi.yaml`）。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/v1/apps` | 应用列表 |
| GET | `/api/v1/transactions` | Transaction 报表（`granularity=min\|hour`，含 avg/p95/p99） |
| GET | `/api/v1/transactions/names` | app 下 type/name 组合 |
| GET | `/api/v1/errors` | 报错大盘（span 错误事务 + event 错误事件，含样本信息） |
| GET | `/api/v1/traces/{traceId}` | 调用树（瀑布流 + LogView 事件） |
| GET | `/api/v1/events` | Event 查询 |
| GET | `/api/v1/metrics` | Metric 查询（分钟 rollup，`raw=true` 带原始点） |
| GET | `/healthz` | 健康检查 |
| POST | `/v1/traces`、`/v1/metrics` | OTLP/HTTP 上报（protobuf / JSON 双编码） |

时间参数 `from`/`to` 支持 RFC3339 与 Unix 秒，默认最近 1 小时。

## 配置

**server（环境变量）**

| 变量 | 默认 | 说明 |
|---|---|---|
| `DOG_ADDR` | `:8080` | HTTP 监听（OTLP 接收与查询 API 共用单端口） |
| `DOG_DB` | `./data/dog.db` | SQLite 文件路径（WAL） |
| `DOG_RAW_TTL` | `168h` | 原始数据保留时长（报表长期保留） |
| `DOG_TTL_INTERVAL` | `1h` | TTL 清理周期 |
| `DOG_AGG_INTERVAL` | `1m` | 聚合轮询周期（游标驱动，崩溃重启自动补齐） |

**SDK（`sdk.Option`）**

| 选项 | 默认 | 说明 |
|---|---|---|
| `WithAppName` | 必填 | 应用名（service.name / 报表 app 维度） |
| `WithEndpoint` | `http://127.0.0.1:8080` | dog server OTLP/HTTP 地址 |
| `WithEnv` / `WithHost` / `WithVersion` | 自动 | resource 维度 |
| `WithBufferDir` | `~/.dog/buffer` | 本地缓冲目录 |
| `WithBufferMaxBytes` / `WithBufferMaxAge` | 256MB / 3 天 | 缓冲上限 |
| `WithReportInterval` | 60s | metrics 上报周期（与分钟聚合对齐） |

## 部署

```bash
docker build -t dog:latest .
docker compose up -d      # 数据卷持久化 /data
```

Kubernetes：

```bash
helm install dog deploy/helm/dog   # Deployment + Service + PVC
```

## 设计取舍

- **OTLP 解析**：直接使用 `go.opentelemetry.io/proto/otlp` 生成类型 +
  `google.golang.org/protobuf` 解码（protobuf/JSON 双支持），不引入 collector 全家桶。
- **聚合**：分钟边界游标驱动，扫描完成分钟在 SQL 内 GROUP BY + 分桶，
  读旧值合并后覆盖写，崩溃重启自动补齐；全新库默认回溯 6h（覆盖停机期缓冲补传数据）。
- **降级缓冲**：SDK 自定义 RoundTripper —— 网络错误/5xx/429 时请求体落盘并返回合成 200，
  重试权收归本地缓冲后台任务（避免 exporter 重试导致重复）；4xx 直接透传不缓冲。
- **Metric 时间语义**：SDK 侧 counter/histogram 使用 delta temporality，
  server 直接按分钟聚合，无需服务端差值累计。
- **存储接口**：`store.IngestStore / AggStore / QueryStore / MaintenanceStore`
  按调用方拆分，SQLite 为默认实现，为将来切换外接存储预留。
- **已知边界（v1）**：p95/p99 为耗时分布桶中点近似；单库 SQLite 适合中小流量
  （可按需切换外接存储实现）；聚合粒度最小 1 分钟。

## 开发

```bash
go build ./... && go vet ./... && go test ./...        # 根模块（server）
cd sdk && go build ./... && go test ./...              # SDK 模块
cd examples/demo && go build ./...                     # demo（replace 本地 sdk）
```
