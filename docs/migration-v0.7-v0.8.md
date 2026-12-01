# 从 v0.7 升级到 v0.8（开发期）

> 本文描述 v0.8 开发预发布版本的升级路径与兼容性边界；在稳定版发布前，不应将其视为正式发布公告。

v0.8 在保持 v0.7 核心可靠语义（at-least-once、显式 ACK、lease token 防陈旧、DELAYED、DLQ、EQ、exact dedup、类型化 payload、独立 `BackendScheduler` 与两阶段自动清理）完全向后兼容的前提下，补齐了 Worker 故障自愈与优雅停机、Redis 热路径与 Sentinel/Cluster 高可用支持、队列流量治理、拦截式中间件、SLI/Scheduler 健康探针以及官方可观测适配器。

- **SQLite** 会在 `start()` 时于单个事务内自动执行 `v2 → v3 → v4` 向前 schema 迁移，并创建 `queue_controls` 与 `scheduler_heartbeats` 元数据表；不需要手工导出重灌，但升级前仍应保留数据库文件备份。
- **Redis Standalone** 保持 v2 keyspace 兼容，无需停机迁移；仅在启用 **Redis Cluster 模式（`cluster_mode=True`）** 时，需要通过可重入的 `migrate_keyspace --target-version 3` 将历史 v1/v2 键迁移到同槽 keyspace v3。

## Python API 兼容性与顶层导出

所有 v0.7 公开接口与签名继续有效（包括单队列 `TaskWorker` / `broker.worker("jobs", ...)` / `submit()` 关键字与 `SubmitRequest` 路径）。`src/taskqx/__init__.py`（`__all__`）新增如下顶层导出：

- **异常与状态/结果模型**：
  - `QueueFullError(TaskqxError)`：队列活跃积压（`READY + DELAYED`）达到 `QueueConfig.max_queue_size` 时抛出；`submit_many(..., atomic=True)` 会整批回滚，`atomic=False` 逐项记录于 `BatchSubmitItemResult.error`。
  - `HandlerTimeoutError(RetryableError, TimeoutError)`：handler 超过 `handler_timeout` 被取消时抛出，默认按可重试异常遵循 `RetryPolicy`（不再把业务自己的 `TimeoutError` 误归类为超时框架错误）。
  - `MessageStatus.CANCELLED = "cancelled"` 与 `CancelResult(message_id, cancelled, status, reason=None)`：配合 `broker.cancel_message(message_id, *, reason=None)` 原子撤销 `READY`/`DELAYED` 消息，并支持 `AutoCleanupConfig.cancelled_ttl`。
  - `AdminBatchResult(queue, dry_run, matched, processed, skipped, errors=(), message_ids=())`：由 `replay_dead_letters`、`replay_expired_messages`、`purge_dead_letters`、`purge_expired` 返回。
- **流量治理、优先级与多队列调度**：
  - `RateLimitConfig(rate_per_second, burst)` 与 `QueueConfig` 新字段：`handler_timeout`、`max_queue_size`、`inline_maintenance`、`inline_maintenance_interval`、`rate_limit`、`max_concurrency`。
  - `SubmitRequest`、`TaskMessage`、`TaskMessage.clone()` 与 `broker.submit()` 新增可选参数：`priority: int = 0`（数值越大越优先，同优先级按 `created_at` FIFO）与 `rate_limit_key: str | None = None`（触发限流/并发上限时无损延迟重放，不消耗 `attempt` 也不入 DLQ）。
  - `QueueStats` 新增 `paused: bool = False`；`TaskBroker` 与 `Admin` 新增持久化 `pause_queue(queue)`、`resume_queue(queue)`、`is_queue_paused(queue)`（暂停阻止新 `claim()`，不影响新提交与在途交付终结）。
  - `QueueSchedulingPolicy`（`"strict_priority"` / `"weighted"`）、`QueueSpec(queue, weight=None)`、`QueueTarget`：允许单个 `TaskWorker` / `broker.worker()` / `broker.run()` 监听多队列并共享统一 `concurrency` 与优雅停机；`TaskWorker.close(timeout=...)` 与 `run(..., shutdown_timeout=..., handle_signals=...)` 支持排空后超时取消而不伪造 ACK。
- **可拦截中间件与可观测适配器**：
  - `SubmitInterceptor`、`AroundHandleInterceptor`、`HandleContext`、`HandleNext`；`Middleware` 新增 `add_submit_interceptor()`、`add_around_handle()`、`has_hooks(event)`、`apply_submit_interceptors()` 及只读属性 `submit_interceptors` / `around_handle_interceptors`。
  - `SubmitInterceptor` 严格在**参数校验之后、envelope 序列化之前**执行，仅允许增改 `SubmitRequest.metadata` 或抛出 `ValidationError`；修改其他任意草稿字段都会抛出 `ValidationError`，且校验失败的请求不会触发拦截器或追踪 Span。
  - `PrometheusMetricsSink`（`taskqx[prometheus]`）、`OpenTelemetryMiddleware` 与 `OpenTelemetryMetricsSink`（`taskqx[otel]`）通过 `__getattr__` 懒加载导出，未安装对应 extra 时基础包不会导入第三方依赖。
- **`BackendCapabilities` 与 `SubmissionCapabilities` 更新**：
  - `BackendCapabilities` 在 SQLite 与 Redis 上均将 `priority`、`rate_limit`、`max_concurrency` 置为 `True`，并新增 `cross_queue_atomic_batch`、`cross_queue_replay`、`global_dedup`（Redis `cluster_mode=True` 时后三项为 `False`）。
  - `SubmissionCapabilities` 新增 `cross_queue_batch_atomic` 与 `global_dedup`（`cluster_mode=True` 时均为 `False`；默认 `RedisSubmissionStore` 的 `global_dedup=False`）。
- **核心 SLI 与删除一致性**：
  - 新增指标 `queue_wait_duration`、`worker_in_flight`（Gauge）、`rate_limited_total`、`cancelled_total`、`lease_lost_total`（`LeaseLostError(..., metric_recorded=...)` 避免重复计数）、`scheduler_ticks_total`、`scheduler_tick_duration`；生命周期事件新增 `queue_paused`、`queue_resumed`、`cancelled`、`rate_limited`。
  - `delete_dead_letter` 与 `delete_expired` 在双后端均原子移除审计条目、主消息记录、清理索引与 `message-index`，操作后 `check_consistency()` 保持零问题。

## SQLite Schema 向前迁移

v0.8 将 `CURRENT_SQLITE_SCHEMA_VERSION` 从 `2` 提升到 `4`，并在 `SQLiteBroker.start()` 中通过单一事务的 `apply_sqlite_migrations()` 自动完成迁移（失败会完整回滚该事务，历史 envelope 与业务 payload 不会被重写）：

1. **`v2 → v3`（优先级队列）**：
   - 为 `messages` 表增加 `priority INTEGER NOT NULL DEFAULT 0`；
   - 重建复合索引 `idx_messages_claim ON messages(queue, status, priority DESC, created_at, id)`，支持优先级出队与同优先级 FIFO。
2. **`v3 → v4`（分布式限流）**：
   - 为 `messages` 表增加 `rate_limit_key TEXT`；
   - 创建 `queue_rate_limits(queue TEXT NOT NULL, limit_key TEXT NOT NULL, tokens REAL NOT NULL, updated_at REAL NOT NULL, PRIMARY KEY (queue, limit_key))`，使用事务内权威时间维护令牌桶。
3. **新增运行元数据表（由 `_initialize()` 通过 `CREATE TABLE IF NOT EXISTS` 创建）**：
   - `queue_controls(queue TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL)`：持久化队列暂停状态。
   - `scheduler_heartbeats(id INTEGER PRIMARY KEY CHECK (id = 1), instance_id TEXT NOT NULL, last_tick_at REAL NOT NULL, duration_seconds REAL NOT NULL, processed_count INTEGER NOT NULL)`：记录最近成功 `BackendScheduler.tick()` 元数据，供只读 `health_check()` 上报 `scheduler` 健康检查（可配置 `scheduler_stale_after` / `scheduler_error_after`）。

`SQLiteBroker` 同时新增对称的 `inline_maintenance: bool = True` 与 `inline_maintenance_interval: float | timedelta = timedelta(0)` 参数（默认值与 v0.7 每次 `claim()` 都内联推进维护的行为 100% 兼容）；若已部署独立 `BackendScheduler`，可显式设为 `inline_maintenance=False` 或按队列在 `QueueConfig` 中覆盖。

升级建议：备份 SQLite 数据库文件后启动新版本调用 `await broker.start()`（或先在副本上验证），并运行 `health_check()` 与 `check_consistency(queue)` 确认状态健康。若需回滚到 v0.7，需在停止 v0.8 后从升级前备份恢复（v0.7 要求 schema version 为 `2`）。

## Redis Sentinel、Cluster Keyspace v3 与热路径变更

### 1. Redis Sentinel 工厂入口

新增 `RedisBroker.from_sentinel(...)` 原生支持主从哨兵拓扑：

```python
from datetime import timedelta
from taskqx import RedisBroker

broker = RedisBroker.from_sentinel(
    [("127.0.0.1", 26379)],
    service_name="mymaster",
    db=2,
    namespace="production",
    inline_maintenance=False,
    blocking_read_timeout=timedelta(seconds=5),
)
```

Sentinel 发生主从切换时，`TaskWorker` 消费循环与心跳循环会自动按带抖动指数退避重连，并在 Redis 重启/主备重建期间于 `NOGROUP` 时自动重建 Consumer Group。

### 2. Redis Cluster Keyspace v3（`cluster_mode=True`）

当连接 Redis Cluster 或启用同槽路由约束时，传入 `cluster_mode=True` 启用 keyspace v3：

- 队列级结构键、消息键、流、ZSet/List/Hash 与队列绑定去重键统一共享 `{<namespace>:queue:<queue>}` hash tag，例如：
  - `{<namespace>:queue:<queue>}:stream`、`ready`、`priority`、`leases`、`delayed`、`expiry`、`ratelimit`、`meta`、`stats`、`serializers`、`dedup-index`、`cleanup:*`
  - `{<namespace>:queue:<queue>}:message:<message_id>`
  - `{<namespace>:queue:<queue>}:dedup:<scope_hash>:<key_hash>`
- 全局键（如 `<namespace>:queues`、`<namespace>:message-index`、`<namespace>:meta:scheduler`）不再与单队列 Lua `KEYS` 混用，全局 `message-index` 更新在 Cluster 模式下拆分为可恢复的两阶段操作。
- 显式能力限制：`cluster_mode=True` 下 `cross_queue_atomic_batch=False`、`cross_queue_replay=False`、`global_dedup=False`。因此 `submit_many(..., atomic=True)` 跨队列提交、跨队列 `target_queue` replay 或传入 `global_dedup=True` 的 `SubmissionStore` 会立即抛出 `UnsupportedCapabilityError`；非原子跨队列 `submit_many(..., atomic=False)` 仍可正常按项提交。

### 3. 迁移到 Keyspace v3（`migrate_keyspace`）

1. 停止**所有**写入该 namespace 的 producer、Worker、scheduler 与交互运维进程，并备份目标 Redis。
2. 先对目标 namespace 运行 dry-run 预览（`--cluster-mode` 会默认采用 `--target-version 3`）：

   ```bash
   taskqx --redis-url redis://127.0.0.1:6379/2 --namespace production redis migrate-keyspace --target-version 3 --json
   ```

3. 确认 `conflicts` 为空后执行 apply：

   ```bash
   taskqx --redis-url redis://127.0.0.1:6379/2 --namespace production redis migrate-keyspace --target-version 3 --apply --yes --json
   ```

4. 重复执行 dry-run 确认 `migrated`、`resumed` 与 `conflicts` 均为空；启动 Cluster 模式服务后对每个活跃队列运行 `queue check-consistency`。

迁移完全可重入：只有目标键已写入并校验通过后，源键才会被 `UNLINK`；同样可在 Python 代码中调用 `await broker.migrate_keyspace(dry_run=..., target_version="3")`。

### 4. `EVALSHA`、消费热路径解耦与 `delete_queue()` 语义

- **脚本缓存**：所有 Redis Lua 调用均经 `RedisScriptCall.execute()` 缓存 SHA1 并优先使用 `EVALSHA`，遇到 `NOSCRIPT` 自动 `SCRIPT LOAD` 并重试（仅当客户端不提供 `evalsha`/`script_load` 时回退 `EVAL`）。
- **消费热路径解耦**：`RedisBroker` 缓存已确认建组的 `(namespace, queue)` 并在 `NOGROUP` 时自愈；`TaskWorker` 对同一队列共享阻塞读取协调器（长阻塞 `XREADGROUP`，支持停机即时唤醒）；`claim()` 内联维护默认以 `inline_maintenance_interval=timedelta(milliseconds=50)` 节流，若已部署独立 `BackendScheduler`，建议设置 `inline_maintenance=False` 以彻底将维护移出消费热路径。`RedisMaintenance.run()` 支持 `batch_size` 有界分页批处理，`health_check()` 改为读取 `{queue}:serializers` 与有界采样，不再无界扫描全部消息 hash。
- **`delete_queue()` 去重索引语义**：`RedisAdmin.delete_queue(queue)` 不再全库扫描 `<namespace>:dedup:*`，而是通过队列级 `{queue}:dedup-index` ZSet（结合归属校验与过期修剪）精准 `UNLINK` 该队列拥有的去重键及全部队列键，并清理 `<namespace>:queues` 与 `<namespace>:message-index`；升级前尚未登记入 `dedup-index` 的历史 legacy dedup key 将依赖原有 Redis TTL 自然过期。

## 新增 CLI 子命令与可选 Extras

### 非交互 CLI 子命令

全局参数新增 `--cluster-mode`（仅适用于 `--redis-url`）。所有输出默认脱敏 `payload`（需显式加 `--include-payload` 查看）；单条写入命令要求 `--yes`，批量变更、迁移与一致性修复要求同时传入 `--apply --yes`（未传 `--apply` 时默认执行 `dry-run`）：

- **队列治理**：
  - `taskqx ... queue list [--cursor CURSOR] [--limit N]`
  - `taskqx ... queue pause QUEUE --yes`
  - `taskqx ... queue resume QUEUE --yes`
  - `taskqx ... queue delete QUEUE --yes`
  - `taskqx ... queue cleanup [QUEUE] [--limit N] --yes`
- **消息取消**：
  - `taskqx ... message cancel MESSAGE_ID [--reason TEXT] --yes`
- **DLQ / EQ 批量与单条治理**：
  - `taskqx ... dlq replay-batch QUEUE [--error-type TYPE] [--workflow-id ID] [--since ISO] [--until ISO] [--limit N] [--target-queue Q] [--dedup-mode keep|remove|replace] [--no-reset-attempt] [--apply --yes]`
  - `taskqx ... dlq delete QUEUE MESSAGE_ID --yes`
  - `taskqx ... dlq purge QUEUE [--error-type TYPE] [--workflow-id ID] [--since ISO] [--until ISO] [--limit N] [--apply --yes]`
  - `taskqx ... eq list QUEUE [--cursor CURSOR] [--limit N]`
  - `taskqx ... eq replay QUEUE MESSAGE_ID [--expires-at ISO] [--target-queue Q] [--dedup-mode keep|remove|replace] --yes`
  - `taskqx ... eq replay-batch QUEUE [--workflow-id ID] [--since ISO] [--until ISO] [--limit N] [--expires-at ISO] [--target-queue Q] [--dedup-mode keep|remove|replace] [--apply --yes]`
  - `taskqx ... eq delete QUEUE MESSAGE_ID --yes`
  - `taskqx ... eq purge QUEUE [--workflow-id ID] [--since ISO] [--until ISO] [--limit N] [--apply --yes]`
- **独立调度器与 Redis 迁移**：
  - `taskqx ... scheduler run [--queue Q ...] [--queues q1,q2] [--interval SEC] [--once] [--max-ticks N]`
  - `taskqx --redis-url ... --namespace ... redis migrate-keyspace [--target-version {2,3}] [--cluster-mode] [--apply --yes]`

### 可选可观测依赖（`taskqx[prometheus]` 与 `taskqx[otel]`）

基础包不新增任何第三方运行时依赖。按需安装官方适配 extra：

```bash
pip install "taskqx[prometheus]"
pip install "taskqx[otel]"
```

- `PrometheusMetricsSink(registry=..., prefix="taskqx", ...)`：支持注入独立 `CollectorRegistry`，并强制将 Prometheus label 限制在 `("backend", "namespace", "queue", "status", "error_type")` 低基数白名单内（高基数维度会被过滤或在 `strict_labels=True` 时拒绝）。
- `OpenTelemetryMiddleware(tracer_provider=..., ...)`：可作为 `middleware=` 传入 Broker 或通过 `.install(existing_middleware)` 挂载，在提交拦截阶段注入 W3C `traceparent` / `tracestate`（无外层活跃 Span 时自动创建 `PRODUCER` Span），并在消费阶段提取上下文建立 `CONSUMER` Span 记录处理结果与异常；`OpenTelemetryMetricsSink` 同样遵循低基数标签约束。
