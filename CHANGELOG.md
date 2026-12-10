# Changelog

本文件记录 dog 项目的显著变更。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本遵循 [SemVer](https://semver.org/lang/zh-CN/)。

## [Unreleased]

### Fixed

- **聚合原子化与幂等（P1-1）**：分钟报表、小时桶重算与游标推进合并为单事务
  `UpsertAggMinute`，分钟行整窗口重算覆盖写（删除累加合并），崩溃/重跑不再双计；
  新增聚合重放幂等测试（直接重放 + 游标回拨 CatchUp 两种场景）
- **退出路径竞态（P1-2）**：后台 worker 由 WaitGroup 跟踪，最终聚合先等在途任务退出
- **SDK Init 并发安全（P1-3/P3-6）**：mutex 串行化，metric 阶段中途失败回收
  已建 TracerProvider（内含 trace exporter）；新增并发 Init 测试（恰一胜者、
  其余 ErrAlreadyInitialized）
- **配置兜底（P1-4）**：全部 duration 环境变量非法或 <=0 回退默认值（防 NewTicker panic）
- **SQLite 写锁（P2-1）**：MaxOpenConns 默认 4 真正生效，DSN 增加 `_txlock=immediate`
- **TTL 分批删除（P2-2）**：rowid IN 子查询 + LIMIT 5000 分批，批间让出写锁
- **未匹配路由归一化（P2-5）**：事务名回退 `METHOD /unmatched`，阻断高基数 footgun
- **查询 API 500 固定文案（P2-9）**：详情进服务端日志；408/429 进缓冲（P3-1）；
  transport 落盘失败关闭响应体（P3-2）；超 32MB 返回 413（P3-3）；
  transaction.Complete 并发安全（P3-7）
- **int64 指标值丢失**：`numberPoint` 按 OTLP `NumberDataPoint` 的 oneof 取值，
  `AsInt`（如 `LogMetricForCount` 计数器）不再恒为 0，`AsDouble` 语义不变
- **sum/gauge 的 rollup 恒 0**：number point 的 `sum` 列改存 NULL 回退到 `value`，
  histogram 仍保留 `sum`；`SUM(COALESCE(sum, value))` 不再被 0 覆盖
- **p95/p99 小样本退化**：percentile target 改为 `max(ceil(p*total), 1)`，
  单样本 60ms 不再命中第一个桶（原 p95=5）；补单样本与小分布回归单测
- **小时报表默认窗口丢上一小时行**：默认 `from=now-1h`、hour 行 ts 为整点时，
  整点前几分钟上一小时行被过滤；hour 查询 from floor 到整点
- **无值 number point 丢弃**：畸形上报（值 oneof 缺失）不再入库计数；
  补 AsDouble 分支与同分钟多点 rollup 回归测试

### Changed

- **分钟粒度报表新增 TTL（P2-3）**：`DOG_REPORT_TTL`（默认 90 天），小时报表长期保留
- **仪表盘元数据查询改走报表表（P2-4）**：ListTxnNames/ListApps 不再全表扫描原始数据
- **查询防护（P2-7/P3-10）**：查询窗口上限 7 天；limit 缺省 100、上限 1000；
  原始指标点单次上限 5000；空结果统一返回 `[]`（P3-9）
- **SQLite 迁移骨架（P3-11/P3-12）**：PRAGMA user_version 有序迁移，
  v2 将 trace 查询索引升级为 (trace_id, start_us) 复合索引
- **HTTP server 超时齐备（P3-4）**；退出路径 Shutdown 与最终聚合拆分独立预算（P3-5）；
  Helm strategy 改为 Recreate（P2-8，匹配 RWO PVC 单副本）
- README「设计取舍/已知边界」补全 P3-14~P3-21 记录项（ingest 幂等窗口、报表查询
  边界语义、迟到数据边界、errors total 双计语义、成环 span、内存占用等）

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
