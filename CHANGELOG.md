# Changelog

本文件记录 dog 项目的显著变更。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本遵循 [SemVer](https://semver.org/lang/zh-CN/)。

## [Unreleased]

### Added

- **server**（`github.com/alomerry/dog`，go 1.25）：
  - OTLP/HTTP 接收端点 `POST /v1/traces`、`POST /v1/metrics`（protobuf/JSON 双编码，官方 proto 生成类型解析）
  - 存储层接口抽象（IngestStore / AggStore / QueryStore / MaintenanceStore）+ 默认 SQLite（modernc.org/sqlite 纯 Go，WAL）
  - 分钟级预聚合 worker：报错大盘（error span + error 事件）、Transaction 报表（count/error/avg/min/max + 耗时分布桶 → p95/p99），分钟 + 小时双粒度，游标驱动崩溃自动补齐
  - TTL 清理 worker：原始数据默认保留 7 天，聚合报表长期保留
  - REST 查询 API：apps / transactions / transactions/names / errors / traces/{id}（瀑布流调用树）/ events / metrics
  - OpenAPI 3.0 文档内嵌，运行时 `GET /openapi.yaml`（源文件 `docs/openapi.yaml`）
  - 单进程优雅退出（信号 → 停接收 → 最终聚合 → 关存储）
- **sdk**（`github.com/alomerry/dog/sdk`，独立 module）：
  - 对齐 cat-go 手感门面（显式 context）：Init/Shutdown、StartTransaction、Transaction(AddData/SetStatus/SetDuration/Complete)、LogEvent/LogError、LogMetricForCount/Duration/Sum
  - 底层 OTel Go SDK 内核（tracer/meter provider + OTLP/HTTP exporter，W3C traceparent 传播）
  - net/http 与 gin 自动埋点中间件（自动根事务、4xx/5xx/panic 记录）
  - 本地文件缓冲补传：上报失败落盘轮转文件，恢复自动补传，容量/天数上限（默认 256MB/3 天）
- **examples/demo**：e2e 演示应用（gin 接入 SDK，含成功/失败/panic/慢请求与背景指标流量）
- **deploy**：Dockerfile（多阶段 CGO_ENABLED=0）、docker-compose.yml（数据卷）、Helm chart（Deployment+Service+PVC）
- **docs**：README（架构/快速上手/API 概览/配置）、CHANGELOG、OpenAPI 文档
