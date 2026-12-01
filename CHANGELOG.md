# Changelog

## 0.8.0

- **运行时韧性与 Redis 高可用 / 热路径优化**：
  - `TaskWorker` 新增瞬态故障指数退避重连、`LeaseLostError` 与终结异常隔离、`handler_timeout`（`HandlerTimeoutError`）及 `shutdown_timeout` / `handle_signals` 优雅停机。
  - Redis 全面升级 `EVALSHA` + `NOSCRIPT` 自动重载、有界分页批量维护、`health_check()` 有界诊断、Consumer Group 缓存与 `NOGROUP` 自愈、多并发槽共享队列级阻塞读取与可节流/可关闭内联维护。
  - 新增 `RedisBroker.from_sentinel(...)` 与 `cluster_mode=True` 同槽 `{<ns>:queue:<queue>}` keyspace v3 及干跑/断点续传迁移工具。
- **队列治理、调度原语与运维闭环**：
  - 新增持久化 `pause_queue` / `resume_queue` / `is_queue_paused` 与提交背压 `max_queue_size`（`QueueFullError` 及 `queue_full_total` 指标）。
  - 新增持久化 `cancel_message()` 与 `MessageStatus.CANCELLED`（`CancelResult`、`AutoCleanupConfig.cancelled_ttl`）。
  - 新增队列级/按 `rate_limit_key` 分布式令牌桶限流（`RateLimitConfig`）与 `max_concurrency` 原子并发上限（无损重调度、不消耗 `attempt`）。
  - 新增 SQLite v4 / Redis 优先级队列（`priority: int = 0`、`BackendCapabilities.priority = True`）与单 Worker 多队列调度（`strict_priority` / `weighted` Stride）。
  - 修复 `delete_dead_letter` / `delete_expired` 主记录与索引残留一致性缺陷，补齐有界批量 Admin API（`AdminBatchResult`）与完整非交互 CLI 子命令。
- **可拦截中间件与开箱即用可观测生态**：
  - 新增提交拦截器（限改 `metadata`）与洋葱模型 `around_handle` 拦截器；上报 `queue_wait_duration`、`worker_in_flight` 及 `BackendScheduler` 持久化心跳与健康探针。
  - 新增零基础依赖负担的可选 extra `taskqx[prometheus]`（`PrometheusMetricsSink`）与 `taskqx[otel]`（`OpenTelemetryMiddleware` / `OpenTelemetryMetricsSink`）。

## 0.7.2

- 新增终态消息自动清理能力（[`AutoCleanupConfig`](src/taskqx/config.py) 默认开启）：
  - `ACKED` 默认在 5 分钟 tombstone 剪枝后于 1 小时后永久删除消息与索引（累计计数保留），支持 `acked_ttl=timedelta(0)` 立即删除及 `0 < acked_ttl <= ack_tombstone_ttl` 跳过剪枝直接删除。
  - 支持在全局与单队列 `QueueConfig(auto_cleanup=...)` 按状态独立配置 `expired_ttl`、`dead_lettered_ttl` 或关闭清理，replay 后的消息自动清除清理标记。
  - Redis 为已 ACK hash 设置原生 `PEXPIRE` 兜底，并在热路径按 `interval` 节流异步执行有界批量 `CLEANUP_TERMINAL`（`UNLINK` + `HDEL` + `LREM -1`）；SQLite 在 `claim()` 内按 `interval` 节流执行有界批量删除，同时提供 `broker.cleanup()` 手动入口。
- 修复冒号持久名称校验测试（允许中间冒号、拒绝前导/纯冒号）与 CI `--extra tui` 依赖配置。

## 0.7.0.dev0 (unreleased)

- 新增独立 `BackendScheduler` 与 broker `scheduler()`：在无 Worker、claim 或 inspect 活动时持续推进 DELAYED due、expiry、lease reclaim 和 ACK tombstone；多实例 tick 保持幂等，失败保留 traceback 并在后续 interval 重试。
- ACK tombstone 到期后改为永久清除业务 envelope，而非删除整条记录；保留 ACKED 状态、attempt、创建/确认时间、serializer、最后操作/原因及 workflow/parent lineage，供 summary 与 TUI 查询，`inspect_message()` 对已清除内容返回 `None`。
- `TaskMessage.clone()` 现在产生深拷贝的 `SubmitRequest` 草稿，`submit()` 接受草稿，`submit_from()` 提供显式派生入口；每次提交生成新的 message identity，默认保留 lineage 并清除 dedup 三元组。
- Redis message hash 改为 queue-scoped keyspace，新增 queue catalog、全局只读 message index、ACK tombstone cleanup index 和可重入 `taskqx redis migrate-keyspace` dry-run/apply 迁移器。
- Worker、scheduler 和状态迁移失败使用安全、可关联的结构化日志；retry 耗尽、reject、终结状态迁移与 scheduler tick 失败保留原始异常 traceback，默认不记录 payload、metadata 或完整 dedup key。
## 0.5.0 (unreleased)

- 新增结构化 `health_check()`：检查 backend 连接、持久化 schema 版本、SQLite 必需索引、Redis Consumer Group、serializer registry 与 namespace 配置。
- SQLite 与 Redis 分别开始持久化 schema/keyspace version，作为后续可回滚迁移和滚动升级的基础。
- `taskqx health` 现在输出完整诊断结果，并在任一错误检查失败时以非零状态退出。
- 新增跨 SQLite/Redis 的只读 `check_consistency()` 与显式 `repair_consistency()`；修复默认 dry-run，CLI 写入操作需要 `--apply --yes`。

## 0.4.0

- 新增 dataclass、TypedDict 和 Pydantic v2 类型化 payload 边界、schema identity 与 poison DLQ 路径。
- 新增 `SubmitRequest.payload_type`、non-atomic 批量逐项结果 `BatchSubmitItemResult`，以及 SQLite/Redis 对称行为。
- 新增 Admin inspect、DLQ/EQ replay 的 keep/remove/replace dedup 策略和安全 CLI。
- replay payload override 现在使用与 submit 相同的归一化、schema 和 payload size 校验。
- 保持 v0.3 `replay_dead_letter(payload=None)` 的“保留原 payload”语义；新增
  `replace_payload=True` 以显式将 payload 改为 JSON `null`。
- `TaskBroker` Protocol 同步 type payload API；Redis 以可选 extra 提供，Pydantic v2 以 `taskqx[pydantic]` 提供。

## 0.3.0

- 新增按 queue 的 `QueueConfig` 与固定配置优先级。
- 新增 SubmissionStore profile 路由和严格 queue/namespace/profile 命名校验。
- 新增标准 `EventSink`、`TaskqxEvent`、Metrics gauge 与 serializer unavailable 错误。
- Redis 的 expiry / lease 明确以 Redis server `TIME` 为权威；启动时会报告显著时钟偏差。
- 修复 SQLite lease 续租遇到 expiry 时的事务回滚，并补齐 SQLite / Redis claim、续租过期路径的
  EQ、`expired` 事件与 `expired_total` 指标一致性。

## 0.2.0

- 新增高层 `TaskWorker` 的 RetryPolicy、异常分类和自动 lease heartbeat。
- 新增 SQLite / Redis 延迟提交与延迟重试，支持 `DELAYED` 状态、过期转 EQ 和重启恢复。
- Worker 的有效重试上限为消息 `max_attempts` 与策略上限的较小值；未配置策略时保持
  v0.1 的消息级重试上限行为。
- 增加 Redis Worker、延迟生命周期、RetryPolicy 边界和取消恢复测试。
- 增加 `py.typed`、迁移说明和 v0.2 验收清单。
