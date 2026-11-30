"""Redis 上的 v0.1 可靠消息 backend。"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, overload

from typing_extensions import Self

from ..capabilities import BackendCapabilities, SubmissionCapabilities
from ..config import AutoCleanupConfig, QueueConfig, normalize_duration_seconds
from ..consistency import (
    ConsistencyIssue,
    ConsistencyReport,
    KeyspaceMigrationReport,
    RepairReport,
)
from ..errors import (
    BrokerClosedError,
    SerializerUnavailableError,
    UnsupportedCapabilityError,
    ValidationError,
)
from ..health import (
    DEFAULT_SCHEDULER_STALE_AFTER,
    HealthCheck,
    HealthReport,
    SchedulerHeartbeat,
    resolve_scheduler_thresholds,
    scheduler_health_check,
)
from ..middleware import AroundHandleInterceptor, Middleware
from ..naming import validate_persistent_name
from ..observability import EventSink, MetricsSink, metric, queue_event
from ..pagination import decode_cursor, encode_cursor, validate_page_limit
from ..payloads import PAYLOAD_UNSET, normalize_payload, reconstruct_payload
from ..retry import RetryPolicy
from ..scheduler import BackendScheduler
from ..serialization import JsonSerializer, Serializer, SerializerRegistry
from ..submission import (
    PreparedSubmission,
    SubmissionObserver,
    SubmissionRouter,
    SubmissionService,
)
from ..submission.redis import (
    RedisStringDedupSubmissionStore as _RedisStringDedupSubmissionStore,
)
from ..submission.redis import (
    RedisStringDedupSubmissionStore as _SubmissionRedisStringDedupSubmissionStore,
)
from ..submission.redis import (
    RedisSubmissionStore as _SubmissionRedisSubmissionStore,
)
from ..types import (
    BatchSubmitItemResult,
    CancelResult,
    ConsumerOptions,
    FinishOutcome,
    MessageState,
    MessageStatus,
    MessageSummary,
    Page,
    QueueStats,
    SubmitRequest,
    SubmitResult,
    TaskMessage,
    utc_now,
    validate_priority,
    validate_rate_limit_key,
)
from ..worker import Handler, QueueSchedulingPolicy, QueueTarget, TaskWorker
from ._time import datetime_from_timestamp as _datetime
from ._time import new_id as _new_id
from ._time import timestamp as _timestamp
from .redis_admin import RedisAdmin
from .redis_calls import (
    is_nogroup_error,
    priority_message_id,
    priority_sort_key,
    set_queue_paused_call,
)
from .redis_components import RedisConsumer, RedisDelivery, _RedisQueueReader
from .redis_maintenance import RedisMaintenance
from .redis_migration import migrate_redis_keyspace
from .redis_observability import RedisObservability
from .redis_state_machine import RedisStateMachine

logger = logging.getLogger(__name__)
_PRIORITY_UNSET: Any = object()
_RATE_LIMIT_KEY_UNSET: Any = object()

_MESSAGE_SUMMARY_FIELDS = (
    "queue",
    "status",
    "attempt",
    "created_at",
    "serializer_name",
    "serializer_version",
    "last_action",
    "last_reason",
    "consumer_id",
    "delivery_id",
    "claimed_at",
    "lease_until",
    "acked_at",
    "workflow_id",
    "parent_id",
    "payload_pruned",
)

_CLOCK_SKEW_WARNING_SECONDS = 5.0
_REDIS_SCHEMA_VERSION = "1"
_REDIS_KEYSPACE_VERSION = "2"
_REDIS_CLUSTER_KEYSPACE_VERSION = "3"
_DEFAULT_INLINE_MAINTENANCE_INTERVAL = timedelta(milliseconds=50)
_DEFAULT_BLOCKING_READ_TIMEOUT = timedelta(seconds=5)


class RedisBroker:
    """使用 Redis Lua 原子迁移实现的异步 v0.1 backend。

    默认命名空间为 ``taskqx``。每个 broker 应使用独立 namespace，便于隔离测试
    或不同业务。支持 Redis standalone、Sentinel（``from_sentinel``）及
    Redis Cluster 同槽 keyspace 模式（``cluster_mode=True``）。
    """

    capabilities = BackendCapabilities(
        distributed_consumers=True,
        high_throughput=True,
        batch_submit=True,
        batch_atomic=True,
        priority=True,
        paginated_observation=True,
        stable_pagination_cursors=False,
        message_status_filter=True,
        rate_limit=True,
        max_concurrency=True,
    )

    def __init__(
        self,
        redis: Any,
        *,
        namespace: str = "taskqx",
        default_max_attempts: int = 3,
        default_dedup_ttl: timedelta | None = None,
        serializer: Serializer | None = None,
        serializer_registry: SerializerRegistry | None = None,
        id_factory: Callable[[], str] = _new_id,
        middleware: Middleware | None = None,
        metrics: MetricsSink | None = None,
        pending_recovery_seconds: float = 1.0,
        submission_store: Any | None = None,
        submission_stores: Mapping[str, Any] | None = None,
        queue_submission_profiles: Mapping[str, str] | None = None,
        consistency_pel_page_size: int = 1_000,
        maintenance_batch_size: int = 100,
        health_sample_size: int = 100,
        queues: Mapping[str, QueueConfig] | None = None,
        default_ack_tombstone_ttl: timedelta = timedelta(minutes=5),
        auto_cleanup: AutoCleanupConfig | None = None,
        event_sink: EventSink | None = None,
        events: EventSink | None = None,
        allow_legacy_names: bool = False,
        cluster_mode: bool = False,
        scheduler_stale_after: float | timedelta = DEFAULT_SCHEDULER_STALE_AFTER,
        scheduler_error_after: float | timedelta | None = None,
        inline_maintenance: bool = True,
        inline_maintenance_interval: float | timedelta = _DEFAULT_INLINE_MAINTENANCE_INTERVAL,
        blocking_read_timeout: float | timedelta = _DEFAULT_BLOCKING_READ_TIMEOUT,
    ) -> None:
        if (
            isinstance(default_max_attempts, bool)
            or not isinstance(default_max_attempts, int)
            or default_max_attempts < 1
            or pending_recovery_seconds < 0
            or isinstance(consistency_pel_page_size, bool)
            or not isinstance(consistency_pel_page_size, int)
            or consistency_pel_page_size < 1
        ):
            raise ValidationError(
                "default_max_attempts 必须大于等于 1，pending_recovery_seconds 不能为负数，consistency_pel_page_size 必须为正数"
            )
        if (
            isinstance(maintenance_batch_size, bool)
            or not isinstance(maintenance_batch_size, int)
            or maintenance_batch_size < 1
        ):
            raise ValidationError("maintenance_batch_size 必须为正整数")
        if (
            isinstance(health_sample_size, bool)
            or not isinstance(health_sample_size, int)
            or health_sample_size < 1
        ):
            raise ValidationError("health_sample_size 必须为正整数")
        if (
            not isinstance(default_ack_tombstone_ttl, timedelta)
            or default_ack_tombstone_ttl.total_seconds() <= 0
        ):
            raise ValidationError("default_ack_tombstone_ttl 必须为正数 timedelta")
        if auto_cleanup is not None and not isinstance(auto_cleanup, AutoCleanupConfig):
            raise ValidationError("auto_cleanup 必须是 AutoCleanupConfig 或 None")
        if not isinstance(cluster_mode, bool):
            raise ValidationError("cluster_mode 必须为 bool")
        if not isinstance(inline_maintenance, bool):
            raise ValidationError("inline_maintenance 必须为 bool")
        inline_interval_seconds = normalize_duration_seconds(
            inline_maintenance_interval,
            "inline_maintenance_interval",
            allow_zero=True,
        )
        assert inline_interval_seconds is not None
        blocking_read_seconds = normalize_duration_seconds(
            blocking_read_timeout,
            "blocking_read_timeout",
            allow_zero=False,
        )
        assert blocking_read_seconds is not None
        self._default_inline_maintenance = inline_maintenance
        self._default_inline_maintenance_interval = inline_interval_seconds
        self._blocking_read_timeout_seconds = blocking_read_seconds
        (
            self._scheduler_stale_after,
            self._scheduler_error_after,
        ) = resolve_scheduler_thresholds(
            default_stale_after=DEFAULT_SCHEDULER_STALE_AFTER.total_seconds(),
            default_error_after=None,
            stale_after=scheduler_stale_after,
            error_after=scheduler_error_after,
        )
        validate_persistent_name(
            namespace, label="namespace", allow_legacy=allow_legacy_names
        )
        self._redis, self._namespace = redis, namespace
        self._allow_legacy_names = allow_legacy_names
        self._cluster_mode = cluster_mode
        self._keyspace_version = (
            _REDIS_CLUSTER_KEYSPACE_VERSION
            if cluster_mode
            else _REDIS_KEYSPACE_VERSION
        )
        self.capabilities = replace(
            type(self).capabilities,
            cross_queue_atomic_batch=not cluster_mode,
            cross_queue_replay=not cluster_mode,
            global_dedup=not cluster_mode,
        )
        self._default_max_attempts, self._default_dedup_ttl = (
            default_max_attempts,
            default_dedup_ttl,
        )
        self._default_queue_config = QueueConfig(
            max_attempts=default_max_attempts, default_dedup_ttl=default_dedup_ttl
        )
        self._default_ack_tombstone_ttl = default_ack_tombstone_ttl
        self._default_auto_cleanup = auto_cleanup or AutoCleanupConfig()
        self._queues = dict(queues or {})
        for queue, config in self._queues.items():
            validate_persistent_name(
                queue, label="queue", allow_legacy=self._allow_legacy_names
            )
            if not isinstance(config, QueueConfig):
                raise ValidationError("queues 的值必须是 QueueConfig")
        self._serializer, self._id_factory = serializer or JsonSerializer(), id_factory
        self.serializer_registry = serializer_registry or SerializerRegistry(
            [self._serializer]
        )
        self._pending_recovery_ms = int(pending_recovery_seconds * 1000)
        self._consistency_pel_page_size = consistency_pel_page_size
        self._maintenance_batch_size = maintenance_batch_size
        self._health_sample_size = health_sample_size
        if event_sink is not None and events is not None:
            raise ValidationError("event_sink 与 events 不能同时配置")
        self.middleware, self.metrics, self.event_sink, self._closed = (
            middleware or Middleware(),
            metrics,
            event_sink or events,
            False,
        )
        self._configure_submission_stores(
            submission_store, submission_stores, queue_submission_profiles
        )
        self._submission_observer = SubmissionObserver(
            backend="redis",
            middleware=self.middleware,
            metrics=self.metrics,
            event_sink=self.event_sink,
            serializer=self._serializer,
        )
        self._submission_service = SubmissionService(self, self._prepare_submission)
        self._clock_skew_checked = False
        self._sentinel: Any | None = None
        self._ensured_groups: set[tuple[str, str]] = set()
        self._queue_readers: set[_RedisQueueReader] = set()
        self._active_worker_coordinators: dict[str, _RedisQueueReader] = {}
        self._observability = RedisObservability(self)
        self._state_machine = RedisStateMachine(self)
        self._maintenance = RedisMaintenance(self)
        self.admin = RedisAdmin(self)

    @classmethod
    def from_url(
        cls, url: str = "redis://127.0.0.1:6379/2", **kwargs: Any
    ) -> RedisBroker:
        """从 URL 创建 Redis asyncio client；需要安装 ``taskqx[redis]``。"""
        try:
            from redis.asyncio import Redis
        except ImportError as exc:
            raise ValidationError("Redis backend 需要安装 taskqx[redis]") from exc
        return cls(Redis.from_url(url, decode_responses=True), **kwargs)

    @classmethod
    def from_sentinel(
        cls,
        sentinels: Sequence[tuple[str, int]],
        service_name: str,
        *,
        db: int | None = None,
        username: str | None = None,
        password: str | None = None,
        min_other_sentinels: int = 0,
        sentinel_kwargs: Mapping[str, Any] | None = None,
        connection_kwargs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> RedisBroker:
        """通过 Redis Sentinel 发现主节点并创建异步 ``RedisBroker``；需要 ``taskqx[redis]``。"""
        try:
            from redis.asyncio.sentinel import Sentinel
        except ImportError as exc:
            raise ValidationError("Redis backend 需要安装 taskqx[redis]") from exc
        if isinstance(sentinels, (str, bytes)) or not isinstance(sentinels, Iterable):
            raise ValidationError("sentinels 必须为非空的 (host, port) 序列")
        normalized_sentinels: list[tuple[str, int]] = []
        for node in sentinels:
            if not isinstance(node, (tuple, list)) or len(node) != 2:
                raise ValidationError("sentinels 的每一项必须为 (host, port) 二元组")
            host, port = node
            if (
                not isinstance(host, str)
                or not host.strip()
                or isinstance(port, bool)
                or not isinstance(port, int)
                or port < 1
                or port > 65535
            ):
                raise ValidationError(
                    "sentinels 节点必须包含有效的非空 host 与 1..65535 端口"
                )
            normalized_sentinels.append((host, port))
        if not normalized_sentinels:
            raise ValidationError("sentinels 必须为非空的 (host, port) 序列")
        if not isinstance(service_name, str) or not service_name.strip():
            raise ValidationError("service_name 必须为非空字符串")
        if (
            isinstance(min_other_sentinels, bool)
            or not isinstance(min_other_sentinels, int)
            or min_other_sentinels < 0
        ):
            raise ValidationError("min_other_sentinels 必须为非负整数")
        if db is not None and (
            isinstance(db, bool) or not isinstance(db, int) or db < 0
        ):
            raise ValidationError("db 必须为非负整数或 None")
        if sentinel_kwargs is not None and not isinstance(sentinel_kwargs, Mapping):
            raise ValidationError("sentinel_kwargs 必须为 Mapping 或 None")
        if connection_kwargs is not None and not isinstance(connection_kwargs, Mapping):
            raise ValidationError("connection_kwargs 必须为 Mapping 或 None")

        client_kwargs: dict[str, Any] = dict(connection_kwargs or {})
        if client_kwargs.get("decode_responses") is False:
            raise ValidationError("RedisBroker 要求 decode_responses=True")
        client_kwargs["decode_responses"] = True
        if db is not None:
            client_kwargs["db"] = db
        else:
            client_kwargs.setdefault("db", 0)
        if username is not None:
            client_kwargs["username"] = username
        if password is not None:
            client_kwargs["password"] = password

        sentinel = Sentinel(
            normalized_sentinels,
            min_other_sentinels=min_other_sentinels,
            sentinel_kwargs=dict(sentinel_kwargs)
            if sentinel_kwargs is not None
            else None,
            **client_kwargs,
        )
        master_client = sentinel.master_for(service_name)
        broker = cls(master_client, **kwargs)
        broker._sentinel = sentinel
        return broker

    def _queue_hash_tag(self, queue: str) -> str:
        return f"{{{self._namespace}:queue:{queue}}}"

    def _queue_key(self, queue: str, kind: str) -> str:
        if self._cluster_mode:
            return f"{self._queue_hash_tag(queue)}:{kind}"
        return f"{self._namespace}:queue:{queue}:{kind}"

    def _message_key(self, queue: str, message_id: str) -> str:
        if self._cluster_mode:
            return f"{self._queue_hash_tag(queue)}:message:{message_id}"
        return f"{self._namespace}:queue:{queue}:message:{message_id}"

    def _message_key_pattern(self, queue: str) -> str:
        if self._cluster_mode:
            return f"{self._queue_hash_tag(queue)}:message:*"
        return f"{self._namespace}:queue:{queue}:message:*"

    def _queue_kind_scan_spec(self, kind: str) -> tuple[str, str, str]:
        if self._cluster_mode:
            return (
                f"{{{self._namespace}:queue:*}}:{kind}",
                f"{{{self._namespace}:queue:",
                f"}}:{kind}",
            )
        return (
            f"{self._namespace}:queue:*:{kind}",
            f"{self._namespace}:queue:",
            f":{kind}",
        )

    def _legacy_message_key(self, message_id: str) -> str:
        return f"{self._namespace}:message:{message_id}"

    def _queue_catalog_key(self) -> str:
        return f"{self._namespace}:queues"

    def _message_index_key(self) -> str:
        return f"{self._namespace}:message-index"

    def _keyspace_version_key(self) -> str:
        return f"{self._namespace}:meta:keyspace_version"

    def _queue_serializers_key(self, queue: str) -> str:
        return self._queue_key(queue, "serializers")

    async def _record_serializer_identity(
        self, queue: str, name: str, version: str
    ) -> None:
        sadd = getattr(self._redis, "sadd", None)
        if callable(sadd):
            await sadd(
                self._queue_serializers_key(queue),
                _encode_serializer_identity(name, version),
            )

    async def _record_queue_dedup(
        self, queue: str, dedup_redis_key: str, expires_at: float
    ) -> None:
        zadd = getattr(self._redis, "zadd", None)
        if callable(zadd):
            await zadd(
                self._queue_key(queue, "dedup-index"), {dedup_redis_key: expires_at}
            )

    def _group_name(self) -> str:
        """返回当前 namespace 内稳定的 Consumer Group 名称。"""

        return "taskqx"

    def _invalidate_group(self, queue: str) -> None:
        """清除指定 queue 在当前 namespace 下的已确认建组缓存。"""

        self._ensured_groups.discard((self._namespace, queue))

    async def _ensure_group(self, queue: str) -> None:
        """幂等创建队列对应的 Redis Stream Consumer Group 并登记 queue。"""

        cache_key = (self._namespace, queue)
        if cache_key in self._ensured_groups:
            return
        try:
            await self._redis.xgroup_create(
                self._queue_key(queue, "stream"),
                self._group_name(),
                id="0",
                mkstream=True,
            )
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        await self._register_queue(queue)
        self._ensured_groups.add(cache_key)

    async def _execute_queue_script(self, queue: str, call: Any) -> Any:
        """Execute one queue-scoped script call, self-healing cached group on NOGROUP."""

        for attempt in range(2):
            try:
                return await call.execute(self._redis)
            except Exception as exc:
                if attempt == 0 and is_nogroup_error(exc):
                    self._invalidate_group(queue)
                    await self._ensure_group(queue)
                    continue
                raise

    async def _xreadgroup_with_group(
        self,
        queue: str,
        consumer_id: str,
        *,
        count: int,
        block: int | None = None,
    ) -> Any:
        """Read from stream via cached Consumer Group, rebuilding automatically on NOGROUP."""

        stream = self._queue_key(queue, "stream")
        group = self._group_name()
        kwargs: dict[str, Any] = {"count": count}
        if block is not None:
            kwargs["block"] = block
        for attempt in range(2):
            await self._ensure_group(queue)
            try:
                return await self._redis.xreadgroup(
                    group,
                    consumer_id,
                    {stream: ">"},
                    **kwargs,
                )
            except Exception as exc:
                if attempt == 0 and is_nogroup_error(exc):
                    self._invalidate_group(queue)
                    continue
                raise

    async def _register_queue(self, queue: str) -> None:
        await self._redis.sadd(self._queue_catalog_key(), queue)

    async def _catalog_queues(self) -> tuple[str, ...]:
        values = await self._redis.smembers(self._queue_catalog_key())
        return tuple(sorted(_as_text(value) for value in values))

    def _schema_key(self) -> str:
        return f"{self._namespace}:meta:schema_version"

    def _scheduler_meta_key(self) -> str:
        return f"{self._namespace}:meta:scheduler"

    def _dedup_key(
        self, scope: str, key: str, *, queue: str | None = None
    ) -> str:
        """以固定长度摘要构造 dedup key，隔离特殊字符与分隔符。"""

        scope_hash = hashlib.sha256(scope.encode()).hexdigest()
        key_hash = hashlib.sha256(key.encode()).hexdigest()
        if self._cluster_mode:
            if queue is None:
                raise UnsupportedCapabilityError(
                    "Cluster 模式下 dedup key 必须绑定到具体 queue"
                )
            return f"{self._queue_hash_tag(queue)}:dedup:{scope_hash}:{key_hash}"
        return f"{self._namespace}:dedup:{scope_hash}:{key_hash}"

    def _validate_queue(self, queue: str) -> None:
        validate_persistent_name(
            queue, label="queue", allow_legacy=self._allow_legacy_names
        )

    def _queue_config(self, queue: str) -> QueueConfig:
        self._validate_queue(queue)
        return self._queues.get(queue, self._default_queue_config)

    def _ack_tombstone_ttl(self, queue: str) -> timedelta:
        return self._queue_config(queue).ack_tombstone_ttl or self._default_ack_tombstone_ttl

    def _auto_cleanup(self, queue: str) -> AutoCleanupConfig:
        config = self._queue_config(queue).auto_cleanup
        return self._default_auto_cleanup if config is None else config

    def _cleanup_ttl_seconds(self, queue: str, status: MessageStatus) -> float:
        ttl = self._auto_cleanup(queue).ttl_for(status)
        return -1.0 if ttl is None else ttl.total_seconds()

    def _inline_maintenance_enabled(self, queue: str) -> bool:
        config = self._queue_config(queue)
        if config.inline_maintenance is not None:
            return config.inline_maintenance
        return self._default_inline_maintenance

    def _inline_maintenance_interval(self, queue: str) -> float:
        config = self._queue_config(queue)
        if config.inline_maintenance_interval is not None:
            seconds = normalize_duration_seconds(
                config.inline_maintenance_interval,
                "QueueConfig.inline_maintenance_interval",
                allow_zero=True,
            )
            assert seconds is not None
            return seconds
        return self._default_inline_maintenance_interval

    def _validate_submission_store(self, store: Any) -> None:
        if self._cluster_mode:
            if (
                isinstance(store, _SubmissionRedisSubmissionStore)
                and not store._cluster_mode
            ):
                raise UnsupportedCapabilityError(
                    "Cluster 模式必须使用 cluster_mode=True 的 Redis SubmissionStore"
                )
            if store.capabilities.global_dedup:
                raise UnsupportedCapabilityError(
                    "Cluster 模式不支持跨队列全局去重（global_dedup=True）的 SubmissionStore"
                )
        elif (
            isinstance(store, _SubmissionRedisSubmissionStore)
            and store._cluster_mode
        ):
            raise UnsupportedCapabilityError(
                "Standalone 模式不能使用 cluster_mode=True 的 Redis SubmissionStore"
            )

    def _configure_submission_stores(
        self,
        submission_store: Any | None,
        submission_stores: Mapping[str, Any] | None,
        queue_submission_profiles: Mapping[str, str] | None,
    ) -> None:
        self._submission_router = SubmissionRouter(
            self,
            default_store=_RedisStringDedupSubmissionStore(self),
            submission_store=submission_store,
            submission_stores=submission_stores,
            queue_submission_profiles=queue_submission_profiles,
        )
        self._submission_stores = self._submission_router.stores
        for store in self._submission_stores.values():
            self._validate_submission_store(store)
        self._queue_submission_profiles = self._submission_router.profiles
        self.submission_store = self._submission_router.default

    def submission_capabilities(self, queue: str) -> SubmissionCapabilities:
        self._validate_queue(queue)
        profile = self._submission_router.profile_for(queue)
        return (
            self.submission_store.capabilities
            if profile == "default"
            else self._submission_router.capabilities(queue)
        )

    def _submission_store_for(self, queue: str) -> Any:
        store = (
            self.submission_store
            if self._submission_router.profile_for(queue) == "default"
            else self._submission_router.for_queue(queue)
        )
        self._validate_submission_store(store)
        return store

    def _ensure_open(self) -> None:
        if self._closed:
            raise BrokerClosedError("broker 已关闭")

    async def _now(self) -> datetime:
        seconds, microseconds = await self._redis.time()
        return datetime.fromtimestamp(
            int(seconds) + int(microseconds) / 1_000_000, timezone.utc
        )

    async def start(self) -> None:
        """验证连接，避免首个业务提交才暴露连接配置错误。"""
        self._ensure_open()
        await self._redis.ping()
        await self._redis.setnx(self._schema_key(), _REDIS_SCHEMA_VERSION)
        for queue in self._queues:
            await self._ensure_group(queue)
        if not self._clock_skew_checked:
            server_now = await self._now()
            skew_seconds = abs((utc_now() - server_now).total_seconds())
            self._clock_skew_checked = True
            if skew_seconds >= _CLOCK_SKEW_WARNING_SECONDS:
                logger.warning(
                    "taskqx Redis server clock differs materially from the application clock; "
                    "Redis time remains authoritative for expiry and leases",
                    extra={
                        "clock_skew_seconds": skew_seconds,
                        "namespace": self._namespace,
                    },
                )

    async def close(self) -> None:
        """关闭底层异步 Redis client。"""
        if not self._closed:
            self._closed = True
            for reader in list(self._queue_readers):
                await reader.close(error=BrokerClosedError("broker 已关闭"))
            await self._maintenance.close()
            await self._redis.aclose()
            if self._sentinel is not None:
                for sentinel_client in getattr(self._sentinel, "sentinels", ()):
                    aclose = getattr(sentinel_client, "aclose", None)
                    if callable(aclose):
                        await aclose()

    def select_namespace(self, namespace: str) -> None:
        """Switch this broker's observation and operation namespace."""

        self._ensure_open()
        validate_persistent_name(
            namespace, label="namespace", allow_legacy=self._allow_legacy_names
        )
        self._namespace = namespace

    async def list_namespaces(self) -> tuple[str, ...]:
        """Return namespaces discovered from Taskqx schema markers."""

        self._ensure_open()
        namespaces: set[str] = set()
        suffix = ":meta:schema_version"
        async for key in self._redis.scan_iter(match=f"*{suffix}"):
            decoded = key.decode() if isinstance(key, bytes) else key
            if decoded.endswith(suffix):
                namespaces.add(decoded[: -len(suffix)])
        return tuple(sorted(namespaces))

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def _encode(self, message: TaskMessage) -> str:
        """将任意 bytes serializer 输出编码为 Redis 安全的 ASCII 文本。"""
        raw = self._serializer.dumps(
            {
                "id": message.id,
                "queue": message.queue,
                "payload": message.payload,
                "metadata": dict(message.metadata),
                "dedup_key": message.dedup_key,
                "dedup_scope": message.dedup_scope,
                "workflow_id": message.workflow_id,
                "parent_id": message.parent_id,
                "created_at": _timestamp(message.created_at),
                "available_at": _timestamp(message.available_at)
                if message.available_at
                else None,
                "expires_at": _timestamp(message.expires_at)
                if message.expires_at
                else None,
                "max_attempts": message.max_attempts,
                "payload_schema_name": message.payload_schema_name,
                "payload_schema_version": message.payload_schema_version,
                "priority": message.priority,
                "rate_limit_key": message.rate_limit_key,
            }
        )
        return base64.b64encode(raw).decode("ascii")

    def _decode(
        self,
        envelope: str,
        serializer_name: str | None = None,
        serializer_version: str | None = None,
    ) -> TaskMessage:
        decoder = (
            self._serializer
            if serializer_name is None
            or (
                serializer_name == self._serializer.name
                and serializer_version == self._serializer.version
            )
            else self.serializer_registry.resolve(
                serializer_name, serializer_version or ""
            )
        )
        value = decoder.loads(base64.b64decode(envelope.encode("ascii")))
        return TaskMessage(
            value["id"],
            value["queue"],
            value["payload"],
            value["metadata"],
            value["dedup_key"],
            value["dedup_scope"],
            value["workflow_id"],
            value["parent_id"],
            _datetime(value["created_at"]) or utc_now(),
            _datetime(value["expires_at"]),
            value["max_attempts"],
            _datetime(value.get("available_at")),
            value.get("payload_schema_name"),
            value.get("payload_schema_version"),
            value.get("priority", 0),
            value.get("rate_limit_key"),
        )

    async def submit(
        self,
        submission: SubmitRequest | None = None,
        *,
        queue: str | None = None,
        payload: Any = PAYLOAD_UNSET,
        metadata: Mapping[str, Any] | None = None,
        dedup_key: str | None = None,
        dedup_scope: str | None = None,
        dedup_ttl: timedelta | None = None,
        delay: timedelta | None = None,
        expires_at: datetime | None = None,
        max_attempts: int | None = None,
        workflow_id: str | None = None,
        parent_id: str | None = None,
        payload_type: type[Any] | None = None,
        priority: int = _PRIORITY_UNSET,
        rate_limit_key: str | None = _RATE_LIMIT_KEY_UNSET,
    ) -> SubmitResult:
        """Submit one draft or use the legacy keyword form.

        Draft input and legacy keywords are mutually exclusive. A persisted
        message is always re-submitted through :meth:`submit_from`, which
        creates a new draft and therefore cannot reuse message identity.
        """

        if submission is not None:
            if (
                any(
                    value is not None
                    for value in (
                        queue,
                        metadata,
                        dedup_key,
                        dedup_scope,
                        dedup_ttl,
                        delay,
                        expires_at,
                        max_attempts,
                        workflow_id,
                        parent_id,
                        payload_type,
                    )
                )
                or payload is not PAYLOAD_UNSET
                or priority is not _PRIORITY_UNSET
                or rate_limit_key is not _RATE_LIMIT_KEY_UNSET
            ):
                raise ValidationError("提交草稿不能与关键字参数混用")
            if not isinstance(submission, SubmitRequest):
                raise ValidationError("submit 只接受 SubmitRequest 或关键字参数")
            return await self._submission_service.submit_request(submission)
        if queue is None or payload is PAYLOAD_UNSET:
            raise ValidationError("submit 必须提供 queue 和 payload")
        return await self._submission_service.submit(
            queue=queue,
            payload=payload,
            metadata=metadata,
            dedup_key=dedup_key,
            dedup_scope=dedup_scope,
            dedup_ttl=dedup_ttl,
            delay=delay,
            expires_at=expires_at,
            max_attempts=max_attempts,
            workflow_id=workflow_id,
            parent_id=parent_id,
            payload_type=payload_type,
            priority=0 if priority is _PRIORITY_UNSET else priority,
            rate_limit_key=None
            if rate_limit_key is _RATE_LIMIT_KEY_UNSET
            else rate_limit_key,
        )

    async def submit_from(self, message: TaskMessage, **overrides: Any) -> SubmitResult:
        """Derive and submit a fresh draft from an immutable persisted message."""

        return await self.submit(message.clone(**overrides))

    async def _prepare_submission(
        self,
        *,
        queue: str,
        payload: Any,
        metadata: Mapping[str, Any] | None = None,
        dedup_key: str | None = None,
        dedup_scope: str | None = None,
        dedup_ttl: timedelta | None = None,
        delay: timedelta | None = None,
        expires_at: datetime | None = None,
        max_attempts: int | None = None,
        workflow_id: str | None = None,
        parent_id: str | None = None,
        payload_type: type[Any] | None = None,
        payload_schema_name: str | None = None,
        payload_schema_version: str | None = None,
        priority: int = 0,
        rate_limit_key: str | None = None,
    ) -> tuple[PreparedSubmission, TaskMessage]:
        """校验请求、生成 ID 并序列化；不在此处触碰 Redis 状态。"""
        self._ensure_open()
        self._validate_queue(queue)
        priority_value = validate_priority(priority)
        rate_limit_key_value = validate_rate_limit_key(rate_limit_key)
        self._submission_store_for(queue)
        if (dedup_key is None) != (dedup_scope is None):
            raise ValidationError("dedup_key 与 dedup_scope 必须同时提供")
        config = self._queue_config(queue)
        ttl = (
            (
                config.default_dedup_ttl
                if queue in self._queues
                else self._default_dedup_ttl
            )
            if dedup_ttl is None
            else dedup_ttl
        )
        if ttl is not None and not isinstance(ttl, timedelta):
            raise ValidationError("dedup_ttl 必须是 timedelta")
        if dedup_key is not None and (ttl is None or ttl.total_seconds() <= 0):
            raise ValidationError("启用去重时必须提供正数 dedup_ttl 或配置默认值")
        attempts = max_attempts if max_attempts is not None else config.max_attempts
        if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
            raise ValidationError("max_attempts 必须大于等于 1")
        now = await self._now()
        if delay is not None and not isinstance(delay, timedelta):
            raise ValidationError("delay 必须是 timedelta")
        if delay is not None and delay.total_seconds() < 0:
            raise ValidationError("delay 不能为负数")
        if expires_at is not None and expires_at.tzinfo is None:
            raise ValidationError("expires_at 必须带时区")
        available_at = now + delay if delay and delay.total_seconds() > 0 else None
        encoded_payload, schema = normalize_payload(payload, payload_type=payload_type)
        message = TaskMessage(
            self._id_factory(),
            queue,
            encoded_payload,
            metadata or {},
            dedup_key,
            dedup_scope,
            workflow_id,
            parent_id,
            now,
            expires_at,
            attempts,
            available_at,
            schema.name if schema else payload_schema_name,
            schema.version if schema else payload_schema_version,
            priority_value,
            rate_limit_key_value,
        )
        envelope = self._encode(message)
        if (
            config.max_payload_bytes is not None
            and len(self._serializer.dumps(encoded_payload)) > config.max_payload_bytes
        ):
            raise ValidationError(
                f"payload 超过 queue {queue!r} 的 max_payload_bytes 限制"
            )
        initial_expired = bool(expires_at and expires_at <= now)
        prepared = PreparedSubmission(
            message.id,
            queue,
            base64.b64decode(envelope.encode("ascii")),
            MessageStatus.EXPIRED.value
            if initial_expired
            else (
                MessageStatus.DELAYED.value
                if available_at
                else MessageStatus.READY.value
            ),
            now,
            int(_timestamp(expires_at) * 1000) if expires_at else None,
            dedup_scope,
            dedup_key,
            int(ttl.total_seconds() * 1000) if ttl else None,
            attempts,
            self._serializer.name,
            self._serializer.version,
            int(_timestamp(available_at) * 1000) if available_at else None,
            workflow_id=message.workflow_id,
            parent_id=message.parent_id,
            max_queue_size=config.max_queue_size,
            priority=priority_value,
            rate_limit_key=rate_limit_key_value,
        )
        return prepared, message

    @overload
    async def submit_many(
        self, messages: list[SubmitRequest], *, atomic: Literal[True] = True
    ) -> list[SubmitResult]: ...

    @overload
    async def submit_many(
        self, messages: list[SubmitRequest], *, atomic: Literal[False]
    ) -> list[BatchSubmitItemResult]: ...

    async def submit_many(
        self, messages: list[SubmitRequest], *, atomic: bool = True
    ) -> list[SubmitResult] | list[BatchSubmitItemResult]:
        """批量提交；non-atomic 模式对每一项独立准备、提交并返回结果。"""

        return await self._submission_service.submit_many(messages, atomic=atomic)

    async def _record_submitted(
        self, prepared: PreparedSubmission, message: TaskMessage, result: SubmitResult
    ) -> None:
        """Publish submission observation after recording global read indexes."""

        if result.accepted:
            await self._register_queue(prepared.queue)
            await self._redis.setnx(
                self._keyspace_version_key(), self._keyspace_version
            )
            await self._redis.hset(
                self._message_index_key(), prepared.message_id, prepared.queue
            )
            await self._record_serializer_identity(
                prepared.queue, prepared.serializer_name, prepared.serializer_version
            )
            if (
                prepared.dedup_key is not None
                and prepared.dedup_scope is not None
                and prepared.dedup_ttl_ms is not None
            ):
                await self._record_queue_dedup(
                    prepared.queue,
                    self._dedup_key(
                        prepared.dedup_scope, prepared.dedup_key, queue=prepared.queue
                    ),
                    _timestamp(prepared.created_at) + prepared.dedup_ttl_ms / 1000.0,
                )
            if prepared.status == MessageStatus.EXPIRED.value:
                expired_ttl = self._auto_cleanup(prepared.queue).ttl_for(
                    MessageStatus.EXPIRED
                )
                if expired_ttl is not None:
                    cleanup_at = _timestamp(prepared.created_at + expired_ttl)
                    await self._redis.hset(
                        self._message_key(prepared.queue, prepared.message_id),
                        "cleanup_at",
                        str(cleanup_at),
                    )
                    await self._redis.zadd(
                        self._queue_key(prepared.queue, "cleanup:expired"),
                        {prepared.message_id: cleanup_at},
                    )
        await self._submission_observer.record(prepared, message, result)

    def _reconstruct_replay_message(
        self,
        message: TaskMessage,
        *,
        queue: str,
        payload: Any = PAYLOAD_UNSET,
        payload_type: type[Any] | None = None,
        metadata: Mapping[str, Any] | None = None,
        expires_at: datetime | None | object = PAYLOAD_UNSET,
    ) -> TaskMessage:
        """Rebuild a replayed envelope through the same payload boundary as submit."""

        encoded, schema_name, schema_version = reconstruct_payload(
            existing_payload=message.payload,
            existing_schema_name=message.payload_schema_name,
            existing_schema_version=message.payload_schema_version,
            payload=payload,
            payload_type=payload_type,
        )
        replayed_expires_at: datetime | None
        if expires_at is PAYLOAD_UNSET:
            replayed_expires_at = message.expires_at
        else:
            assert expires_at is None or isinstance(expires_at, datetime)
            replayed_expires_at = expires_at
        replayed = replace(
            message,
            queue=queue,
            payload=encoded,
            metadata=message.metadata if metadata is None else metadata,
            expires_at=replayed_expires_at,
            payload_schema_name=schema_name,
            payload_schema_version=schema_version,
        )
        self._validate_queue(replayed.queue)
        config = self._queue_config(replayed.queue)
        if (
            config.max_payload_bytes is not None
            and len(self._serializer.dumps(encoded)) > config.max_payload_bytes
        ):
            raise ValidationError(
                f"payload 超过 queue {replayed.queue!r} 的 max_payload_bytes 限制"
            )
        self._encode(replayed)
        return replayed

    def _register_queue_reader(self, reader: _RedisQueueReader) -> None:
        self._queue_readers.add(reader)

    def _unregister_queue_reader(self, reader: _RedisQueueReader) -> None:
        self._queue_readers.discard(reader)

    @overload
    @contextmanager
    def _worker_reader_scope(
        self, queue_options: str, options: ConsumerOptions
    ) -> Iterator[_RedisQueueReader]: ...

    @overload
    @contextmanager
    def _worker_reader_scope(
        self, queue_options: Mapping[str, ConsumerOptions], options: None = None
    ) -> Iterator[dict[str, _RedisQueueReader]]: ...

    @contextmanager
    def _worker_reader_scope(
        self,
        queue_options: str | Mapping[str, ConsumerOptions],
        options: ConsumerOptions | None = None,
    ) -> Iterator[_RedisQueueReader | dict[str, _RedisQueueReader]]:
        self._ensure_open()
        resolved: dict[str, ConsumerOptions] = (
            {queue_options: options or ConsumerOptions()}
            if isinstance(queue_options, str)
            else dict(queue_options)
        )
        for queue in resolved:
            self._validate_queue(queue)
        coordinators = {
            queue: _RedisQueueReader(self, queue, poll_interval=opts.poll_interval)
            for queue, opts in resolved.items()
        }
        previous_map = {
            queue: self._active_worker_coordinators.get(queue)
            for queue in coordinators
        }
        self._active_worker_coordinators.update(coordinators)
        try:
            yield (
                coordinators[queue_options]
                if isinstance(queue_options, str)
                else coordinators
            )
        finally:
            for queue, prev in previous_map.items():
                if prev is None:
                    self._active_worker_coordinators.pop(queue, None)
                else:
                    self._active_worker_coordinators[queue] = prev
            for coordinator in coordinators.values():
                if not coordinator._consumers:
                    self._unregister_queue_reader(coordinator)

    def consumer(
        self,
        queue: str,
        *,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
    ) -> RedisConsumer:
        """创建多进程安全的异步消费者。"""
        self._ensure_open()
        self._validate_queue(queue)
        chosen = options or ConsumerOptions(
            lease_seconds=self._queue_config(queue).lease.total_seconds()
        )
        if (
            chosen.lease_seconds <= 0
            or chosen.poll_interval < 0
            or chosen.concurrency < 1
        ):
            raise ValidationError("消费者参数必须有效")
        coordinator = self._active_worker_coordinators.get(queue)
        consumer = RedisConsumer(
            self,
            queue,
            consumer_id or self._id_factory(),
            chosen,
            coordinator=coordinator,
        )
        if coordinator is not None:
            coordinator.attach(consumer)
        return consumer

    def scheduler(
        self,
        *,
        queues: Iterable[str] | None = None,
        interval: timedelta = timedelta(seconds=1),
        instance_id: str | None = None,
    ) -> BackendScheduler:
        """Create a backend-only lifecycle scheduler."""

        return BackendScheduler(
            self, queues=queues, interval=interval, instance_id=instance_id
        )

    async def _record_scheduler_heartbeat(
        self,
        *,
        instance_id: str,
        duration_seconds: float,
        processed_count: int,
    ) -> None:
        self._ensure_open()
        now = await self._now()
        await self._redis.hset(
            self._scheduler_meta_key(),
            mapping={
                "instance_id": instance_id,
                "last_tick_at": str(_timestamp(now)),
                "duration_seconds": f"{duration_seconds:.6f}",
                "processed_count": str(int(processed_count)),
            },
        )

    async def _scheduler_queues(self) -> tuple[str, ...]:
        """Discover queues from the persisted catalog without maintenance."""

        self._ensure_open()
        catalog = await self._catalog_queues()
        if catalog:
            return catalog
        queues: set[str] = set()
        match, prefix, suffix = self._queue_kind_scan_spec("stats")
        async for raw_key in self._redis.scan_iter(match=match):
            key = _as_text(raw_key)
            if key.startswith(prefix) and key.endswith(suffix):
                queues.add(key[len(prefix) : -len(suffix)])
        return tuple(sorted(queues))

    def worker(
        self,
        queue: QueueTarget,
        handler: Handler,
        *,
        concurrency: int | None = None,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
        retry_policy: RetryPolicy | None = None,
        heartbeat_seconds: float | None = None,
        payload_type: type[Any] | None = None,
        handler_timeout: float | timedelta | None = None,
        around_handle: Iterable[AroundHandleInterceptor] | None = None,
        scheduling_policy: QueueSchedulingPolicy | str | None = None,
    ) -> TaskWorker:
        """创建一个真正受 ``concurrency`` 限制的 Worker。"""
        effective_concurrency = (
            concurrency
            if concurrency is not None
            else (
                options.concurrency
                if options is not None
                else ConsumerOptions().concurrency
            )
        )
        return TaskWorker(
            self,
            queue,
            handler,
            concurrency=effective_concurrency,
            consumer_id=consumer_id,
            options=options,
            retry_policy=retry_policy,
            heartbeat_seconds=heartbeat_seconds,
            payload_type=payload_type,
            handler_timeout=handler_timeout,
            around_handle=around_handle,
            scheduling_policy=scheduling_policy,
        )

    async def run(
        self,
        queue: QueueTarget,
        handler: Handler,
        *,
        concurrency: int | None = None,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
        retry_policy: RetryPolicy | None = None,
        heartbeat_seconds: float | None = None,
        payload_type: type[Any] | None = None,
        handler_timeout: float | timedelta | None = None,
        shutdown_timeout: float | timedelta | None = None,
        handle_signals: bool = False,
        around_handle: Iterable[AroundHandleInterceptor] | None = None,
        scheduling_policy: QueueSchedulingPolicy | str | None = None,
    ) -> None:
        await self.worker(
            queue,
            handler,
            concurrency=concurrency,
            consumer_id=consumer_id,
            options=options,
            retry_policy=retry_policy,
            heartbeat_seconds=heartbeat_seconds,
            payload_type=payload_type,
            handler_timeout=handler_timeout,
            around_handle=around_handle,
            scheduling_policy=scheduling_policy,
        ).run(shutdown_timeout=shutdown_timeout, handle_signals=handle_signals)

    async def _claim(
        self, queue: str, consumer_id: str, lease_seconds: float
    ) -> RedisDelivery | None:
        return await self._state_machine.claim(queue, consumer_id, lease_seconds)

    async def _claim_entry(
        self,
        queue: str,
        consumer_id: str,
        lease_seconds: float,
        entry_id: str,
        fields: Mapping[Any, Any],
    ) -> RedisDelivery | None:
        return await self._state_machine.claim_entry(
            queue, consumer_id, lease_seconds, entry_id, fields
        )

    async def _claim_entry_outcome(
        self,
        queue: str,
        consumer_id: str,
        lease_seconds: float,
        entry_id: str,
        fields: Mapping[Any, Any],
    ) -> tuple[RedisDelivery | None, str | None, str]:
        return await self._state_machine.claim_entry_outcome(
            queue, consumer_id, lease_seconds, entry_id, fields
        )

    async def _finish(
        self,
        delivery: RedisDelivery,
        action: str,
        reason: str | None = None,
        error: BaseException | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome:
        return await self._state_machine.finish(
            delivery, action, reason, error, delay, max_attempts
        )

    async def _extend(self, delivery: RedisDelivery, seconds: float | None) -> datetime:
        return await self._state_machine.extend(delivery, seconds)

    async def _recover_uncommitted_pel(
        self, queue: str, *, batch_size: int | None = None
    ) -> int:
        return await self._state_machine.recover_uncommitted_pel(
            queue, batch_size=batch_size
        )

    async def _emit_maintenance_event(
        self,
        queue: str,
        message_id: str,
        name: str,
        status: str,
        *,
        reason: str | None = None,
        error_type: str | None = None,
        metric_name: str | None = None,
    ) -> None:
        await self._observability.maintenance(
            queue,
            message_id,
            name,
            status,
            reason=reason,
            error_type=error_type,
            metric_name=metric_name,
        )

    async def maintain(
        self, queue: str | None = None, *, batch_size: int | None = None
    ) -> int:
        """回收已到期租约，并把 READY/LEASED 的过期消息移入 EQ。"""
        return await self._maintenance.run(queue, batch_size=batch_size)

    async def cleanup(
        self, queue: str | None = None, *, limit: int | None = None
    ) -> int:
        """按配置的保留策略批量清理已到期的终态消息。"""
        return await self._maintenance.cleanup(queue, limit=limit)

    async def cancel_message(
        self, message_id: str, *, reason: str | None = None
    ) -> CancelResult:
        """原子撤销处于 READY 或 DELAYED 状态的消息，绝不干扰在途或终态消息。"""
        return await self._state_machine.cancel_message(message_id, reason=reason)

    async def _is_queue_paused(self, queue: str) -> bool:
        hget = getattr(self._redis, "hget", None)
        if not callable(hget):
            return False
        value = await hget(self._queue_key(queue, "meta"), "paused")
        return value is not None and _as_text(value) == "1"

    async def _set_queue_paused(self, queue: str, *, paused: bool) -> bool:
        self._ensure_open()
        self._validate_queue(queue)
        now = await self._now()
        changed = await set_queue_paused_call(
            self,
            queue=queue,
            paused=paused,
            updated_at=_timestamp(now),
        ).execute(self._redis)
        return int(changed) == 1

    async def pause_queue(self, queue: str) -> None:
        """持久化暂停指定队列消费；已投递与新提交不受影响。"""
        if await self._set_queue_paused(queue, paused=True):
            await queue_event(
                self.middleware,
                "queue_paused",
                queue,
                status="paused",
                backend="redis",
                event_sink=self.event_sink,
            )

    async def resume_queue(self, queue: str) -> None:
        """恢复已暂停队列的消费，使待处理消息立即继续被领取。"""
        if await self._set_queue_paused(queue, paused=False):
            await queue_event(
                self.middleware,
                "queue_resumed",
                queue,
                status="active",
                backend="redis",
                event_sink=self.event_sink,
            )

    async def is_queue_paused(self, queue: str) -> bool:
        """读取持久化队列暂停状态。"""
        self._ensure_open()
        self._validate_queue(queue)
        return await self._is_queue_paused(queue)

    async def _read_queue_stats(self, queue: str) -> QueueStats:
        stats = await self._redis.hgetall(self._queue_key(queue, "stats"))
        (
            ready,
            leased,
            delayed,
            first_ready,
            dead_letters,
            expired,
            paused,
        ) = await asyncio.gather(
            self._redis.zcard(self._queue_key(queue, "ready")),
            self._redis.zcard(self._queue_key(queue, "leases")),
            self._redis.zcard(self._queue_key(queue, "delayed")),
            self._redis.zrange(self._queue_key(queue, "ready"), 0, 0, withscores=True),
            self._redis.llen(self._queue_key(queue, "dlq")),
            self._redis.llen(self._queue_key(queue, "eq")),
            self._is_queue_paused(queue),
        )
        earliest = _datetime(float(first_ready[0][1])) if first_ready else None
        return QueueStats(
            queue,
            int(ready),
            int(leased),
            int(dead_letters),
            int(expired),
            earliest,
            int(stats.get("submitted_total", 0)),
            int(stats.get("acked_total", 0)),
            int(stats.get("retried_total", 0)),
            int(stats.get("reclaimed_total", 0)),
            int(stats.get("dead_lettered_total", 0)),
            int(delayed),
            paused=paused,
        )

    async def inspect(self, queue: str) -> QueueStats:
        """读取队列实时计数与累计计数。"""
        await self.maintain(queue)
        result = await self._read_queue_stats(queue)
        await metric(self.metrics, "queue_ready", float(result.ready), queue=queue)
        await metric(self.metrics, "queue_leased", float(result.leased), queue=queue)
        await metric(self.metrics, "queue_delayed", float(result.delayed), queue=queue)
        return result

    async def observe_queue(self, queue: str) -> QueueStats:
        """Read a queue snapshot without maintenance or metrics emission."""

        self._validate_queue(queue)
        return await self._read_queue_stats(queue)

    async def inspect_message(self, message_id: str) -> TaskMessage | None:
        """按稳定 message ID 查询原始业务消息，不改变其状态。"""

        queue = await self._message_queue(message_id)
        if queue is None:
            return None
        fields = await self._redis.hgetall(self._message_key(queue, message_id))
        if not fields:
            fields = await self._redis.hgetall(self._legacy_message_key(message_id))
        if not fields:
            return None
        if fields.get("payload_pruned") == "1" or "envelope" not in fields:
            return None
        return self._decode(
            fields["envelope"],
            fields.get("serializer_name"),
            fields.get("serializer_version"),
        )

    async def _message_queue(self, message_id: str) -> str | None:
        queue = await self._redis.hget(self._message_index_key(), message_id)
        if queue is not None:
            return _as_text(queue)
        for candidate in await self._catalog_queues():
            if await self._redis.exists(self._message_key(candidate, message_id)):
                return candidate
        if await self._redis.exists(self._legacy_message_key(message_id)):
            fields = await self._redis.hgetall(self._legacy_message_key(message_id))
            value = fields.get("queue", fields.get(b"queue"))
            return _as_text(value) if value is not None else None
        return None

    async def observe_message(self, message_id: str) -> TaskMessage | None:
        """Read one message without changing Redis state."""

        return await self.inspect_message(message_id)

    async def list_queues(
        self, *, cursor: str | None = None, limit: int = 100
    ) -> Page[QueueStats]:
        """List queues from their persisted stats keys.

        Redis SCAN cursors are deliberately documented as best-effort rather than
        stable snapshots; concurrent writes can reorder or repeat entries.
        """

        limit = validate_page_limit(limit)
        values = decode_cursor(cursor, size=1)
        offset = 0 if values is None else values[0]
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValidationError("cursor 不属于 Redis 队列目录")
        queues = await self._catalog_queues()
        if not queues:
            queues = await self._scheduler_queues()
        selected = queues[offset : offset + limit]
        next_offset = offset + len(selected)
        return Page(
            tuple([await self.observe_queue(queue) for queue in selected]),
            encode_cursor(next_offset) if next_offset < len(queues) else None,
            len(queues),
        )

    async def list_message_summaries(
        self,
        queue: str,
        *,
        status: MessageStatus | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page[MessageSummary]:
        """Read a bounded Redis metadata scan without decoding payloads."""

        self._validate_queue(queue)
        limit = validate_page_limit(limit)
        if status is not None and not isinstance(status, MessageStatus):
            raise ValidationError("status 必须是 MessageStatus")
        scan_cursor = self._scan_cursor(cursor)
        items: list[MessageSummary] = []
        seen_keys: set[str] = set()
        match = self._message_key_pattern(queue)
        while len(items) < limit:
            scan_cursor, keys = await self._scan_queue_page(
                queue, cursor=scan_cursor, match=match, count=max(10, limit * 2)
            )
            for key in keys:
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                values = await self._redis.hmget(key, _MESSAGE_SUMMARY_FIELDS)
                fields = {
                    name: value
                    for name, value in zip(_MESSAGE_SUMMARY_FIELDS, values, strict=True)
                    if value is not None
                }
                if not fields:
                    continue
                message_status = MessageStatus(fields["status"])
                if status is not None and message_status is not status:
                    continue
                items.append(
                    self._message_summary_from_fields(
                        _as_text(key).rsplit(":", 1)[-1], fields, message_status
                    )
                )
                if len(items) == limit:
                    break
            if scan_cursor == 0:
                break
        next_cursor = encode_cursor(scan_cursor) if scan_cursor != 0 else None
        return Page(tuple(items), next_cursor, None)

    async def list_messages(
        self,
        queue: str,
        *,
        status: MessageStatus | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page[MessageState]:
        """Read a bounded best-effort Redis message scan for one queue."""

        self._validate_queue(queue)
        limit = validate_page_limit(limit)
        if status is not None and not isinstance(status, MessageStatus):
            raise ValidationError("status 必须是 MessageStatus")
        scan_cursor = self._scan_cursor(cursor)
        items: list[MessageState] = []
        seen_keys: set[str] = set()
        match = self._message_key_pattern(queue)
        while len(items) < limit:
            scan_cursor, keys = await self._scan_queue_page(
                queue, cursor=scan_cursor, match=match, count=max(10, limit * 2)
            )
            for key in keys:
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                fields = await self._redis.hgetall(key)
                if _as_text(fields.get("queue", fields.get(b"queue"))) != queue:
                    continue
                if fields.get("payload_pruned") == "1":
                    continue
                message_status = MessageStatus(fields["status"])
                if status is not None and message_status is not status:
                    continue
                items.append(self._message_state_from_fields(fields, message_status))
                if len(items) == limit:
                    break
            if scan_cursor == 0:
                break
        next_cursor = encode_cursor(scan_cursor) if scan_cursor != 0 else None
        return Page(tuple(items), next_cursor, None)

    async def _scan_queue_page(
        self, queue: str, *, cursor: int, match: str, count: int
    ) -> tuple[int, list[str]]:
        """Run one SCAN step, unwrapping RedisCluster single-node cursors safely."""
        get_node_from_key = getattr(self._redis, "get_node_from_key", None)
        kwargs: dict[str, Any] = {"cursor": cursor, "match": match, "count": count}
        if self._cluster_mode and callable(get_node_from_key):
            kwargs["target_nodes"] = get_node_from_key(self._queue_key(queue, "stats"))
        next_cursor, batch = await self._redis.scan(**kwargs)
        keys = [_as_text(key) for key in batch]
        if isinstance(next_cursor, Mapping):
            if len(next_cursor) == 1:
                return int(next(iter(next_cursor.values()))), keys
            if any(int(val) != 0 for val in next_cursor.values()):
                all_keys = list(keys)
                seen = set(all_keys)
                async for raw_key in self._redis.scan_iter(match=match):
                    text_key = _as_text(raw_key)
                    if text_key not in seen:
                        seen.add(text_key)
                        all_keys.append(text_key)
                return 0, all_keys
            return 0, keys
        return int(next_cursor), keys

    @staticmethod
    def _scan_cursor(cursor: str | None) -> int:
        values = decode_cursor(cursor, size=1)
        value = 0 if values is None else values[0]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValidationError("cursor 不属于 Redis 扫描")
        return value

    def _message_state_from_fields(
        self, fields: Mapping[str, str], status: MessageStatus
    ) -> MessageState:
        def timestamp(name: str) -> datetime | None:
            value = fields.get(name)
            return _datetime(float(value)) if value else None

        return MessageState(
            message=self._decode(
                fields["envelope"],
                fields.get("serializer_name"),
                fields.get("serializer_version"),
            ),
            status=status,
            attempt=int(fields["attempt"]),
            last_action=fields.get("last_action") or None,
            last_reason=fields.get("last_reason") or None,
            consumer_id=fields.get("consumer_id") or None,
            delivery_id=fields.get("delivery_id") or None,
            claimed_at=timestamp("claimed_at"),
            lease_until=timestamp("lease_until"),
        )

    def _message_summary_from_fields(
        self, message_id: str, fields: Mapping[str, str], status: MessageStatus
    ) -> MessageSummary:
        def timestamp(name: str) -> datetime | None:
            value = fields.get(name)
            return _datetime(float(value)) if value else None

        return MessageSummary(
            message_id=message_id,
            queue=fields["queue"],
            status=status,
            attempt=int(fields["attempt"]),
            created_at=timestamp("created_at") or utc_now(),
            serializer_name=fields.get("serializer_name", "json"),
            serializer_version=fields.get("serializer_version", "1"),
            last_action=fields.get("last_action") or None,
            last_reason=fields.get("last_reason") or None,
            consumer_id=fields.get("consumer_id") or None,
            delivery_id=fields.get("delivery_id") or None,
            claimed_at=timestamp("claimed_at"),
            lease_until=timestamp("lease_until"),
            acked_at=timestamp("acked_at"),
            workflow_id=fields.get("workflow_id") or None,
            parent_id=fields.get("parent_id") or None,
            payload_pruned=fields.get("payload_pruned") == "1",
        )

    async def _bounded_scan(
        self, *, match: str, limit: int, max_steps: int = 20
    ) -> list[str]:
        """Scan up to ``limit`` keys using at most ``max_steps`` SCAN commands."""
        scan = getattr(self._redis, "scan", None)
        if not callable(scan):
            scan_iter = getattr(self._redis, "scan_iter", None)
            if not callable(scan_iter):
                return []
            found: list[str] = []
            async for raw_key in scan_iter(match=match):
                found.append(_as_text(raw_key))
                if len(found) >= limit:
                    break
            return found
        cursor: Any = 0
        keys: list[str] = []
        seen: set[str] = set()
        for _ in range(max_steps):
            cursor, batch = await scan(
                cursor=cursor, match=match, count=max(10, limit)
            )
            for raw_key in batch:
                key = _as_text(raw_key)
                if key not in seen:
                    seen.add(key)
                    keys.append(key)
                    if len(keys) >= limit:
                        return keys
            if isinstance(cursor, Mapping):
                if any(int(val) != 0 for val in cursor.values()):
                    scan_iter = getattr(self._redis, "scan_iter", None)
                    if callable(scan_iter):
                        async for raw_key in scan_iter(match=match):
                            key = _as_text(raw_key)
                            if key not in seen:
                                seen.add(key)
                                keys.append(key)
                                if len(keys) >= limit:
                                    return keys
                break
            if cursor == 0:
                break
        return keys

    async def _discover_health_queues(self) -> set[str]:
        queues = set(self._queues)
        catalog: tuple[str, ...] = ()
        smembers = getattr(self._redis, "smembers", None)
        if callable(smembers):
            catalog = await self._catalog_queues()
            queues.update(catalog)
        if not catalog:
            match, stream_prefix, stream_suffix = self._queue_kind_scan_spec("stream")
            for key in await self._bounded_scan(
                match=match,
                limit=self._health_sample_size,
            ):
                if key.startswith(stream_prefix) and key.endswith(stream_suffix):
                    queues.add(key[len(stream_prefix) : -len(stream_suffix)])
        return queues

    async def _sample_message_keys_for_health(
        self, *, keyspace_version: str | None
    ) -> list[str]:
        limit = self._health_sample_size
        sampled: list[str] = []
        hscan = getattr(self._redis, "hscan", None)
        if callable(hscan):
            cursor = 0
            for _ in range(20):
                cursor, entries = await hscan(
                    self._message_index_key(), cursor=cursor, count=max(10, limit)
                )
                items = entries.items() if isinstance(entries, Mapping) else entries
                for raw_id, raw_queue in items:
                    sampled.append(
                        self._message_key(_as_text(raw_queue), _as_text(raw_id))
                    )
                    if len(sampled) >= limit:
                        return sampled
                if cursor == 0:
                    break
        if not sampled and keyspace_version != self._keyspace_version:
            patterns = (
                (
                    f"{{{self._namespace}:queue:*}}:message:*",
                    f"{self._namespace}:queue:*:message:*",
                    f"{self._namespace}:message:*",
                )
                if self._cluster_mode
                else (
                    f"{self._namespace}:queue:*:message:*",
                    f"{self._namespace}:message:*",
                )
            )
            for pattern in patterns:
                remaining = limit - len(sampled)
                if remaining <= 0:
                    break
                sampled.extend(
                    await self._bounded_scan(match=pattern, limit=remaining)
                )
        return sampled[:limit]

    async def _inspect_message_serializers_for_health(
        self, keys: list[str], unavailable: list[str]
    ) -> int:
        legacy_messages = 0
        hmget = getattr(self._redis, "hmget", None)
        for key in keys:
            if callable(hmget):
                raw_status, raw_name, raw_version = await hmget(
                    key, ("status", "serializer_name", "serializer_version")
                )
                if raw_status is None:
                    continue
            else:
                fields = await self._redis.hgetall(key)
                if not fields:
                    continue
                raw_name = fields.get("serializer_name", fields.get(b"serializer_name"))
                raw_version = fields.get(
                    "serializer_version", fields.get(b"serializer_version")
                )
            if raw_name is None or raw_version is None:
                legacy_messages += 1
                continue
            name, version = _as_text(raw_name), _as_text(raw_version)
            try:
                self.serializer_registry.resolve(name, version)
            except SerializerUnavailableError:
                unavailable.append(f"{name}@{version}")
        return legacy_messages

    async def health_check(
        self,
        *,
        scheduler_stale_after: float | timedelta | None = None,
        scheduler_error_after: float | timedelta | None = None,
    ) -> HealthReport:
        """Run strictly read-only, bounded Redis diagnostics without claiming or modifying messages."""

        stale_after, error_after = resolve_scheduler_thresholds(
            default_stale_after=self._scheduler_stale_after,
            default_error_after=self._scheduler_error_after,
            stale_after=scheduler_stale_after,
            error_after=scheduler_error_after,
        )
        if self._closed:
            return HealthReport(
                False,
                "redis",
                self._namespace,
                (HealthCheck("connection", "error", "broker is closed"),),
            )
        try:
            await self._redis.ping()
        except Exception as exc:  # noqa: BLE001 - report client failures as diagnostics
            return HealthReport(
                False,
                "redis",
                self._namespace,
                (HealthCheck("connection", "error", f"{type(exc).__name__}: {exc}"),),
            )

        checks: list[HealthCheck] = [HealthCheck("connection", "ok")]
        try:
            schema_version = await self._redis.get(self._schema_key())
            schema_version = (
                _as_text(schema_version) if schema_version is not None else None
            )
            checks.append(
                HealthCheck(
                    "schema_version",
                    "ok" if schema_version == _REDIS_SCHEMA_VERSION else "error",
                    None
                    if schema_version == _REDIS_SCHEMA_VERSION
                    else f"expected {_REDIS_SCHEMA_VERSION}, found {schema_version!r}",
                )
            )
        except Exception as exc:  # noqa: BLE001 - report client failures as diagnostics
            checks.append(
                HealthCheck("schema_version", "error", f"{type(exc).__name__}: {exc}")
            )

        checks.append(HealthCheck("namespace", "ok", self._namespace))
        missing_configured_groups: list[str] = []
        missing_dynamic_groups: list[str] = []
        unavailable: list[str] = []
        queues: set[str] = set()
        try:
            queues = await self._discover_health_queues()
            for queue in sorted(queues):
                stream = self._queue_key(queue, "stream")
                if not await self._redis.exists(stream):
                    (
                        missing_configured_groups
                        if queue in self._queues
                        else missing_dynamic_groups
                    ).append(queue)
                    continue
                groups = await self._redis.xinfo_groups(stream)
                names = {
                    _as_text(group.get("name", group.get(b"name"))) for group in groups
                }
                if self._group_name() not in names:
                    (
                        missing_configured_groups
                        if queue in self._queues
                        else missing_dynamic_groups
                    ).append(queue)
            checks.append(
                HealthCheck(
                    "consumer_groups",
                    "error"
                    if missing_configured_groups
                    else "warning"
                    if missing_dynamic_groups
                    else "ok",
                    (
                        f"missing configured group {self._group_name()!r}: {', '.join(missing_configured_groups)}"
                        if missing_configured_groups
                        else f"missing dynamic group {self._group_name()!r}: {', '.join(missing_dynamic_groups)}"
                        if missing_dynamic_groups
                        else None
                    ),
                )
            )
        except Exception as exc:  # noqa: BLE001 - report client failures as diagnostics
            checks.append(
                HealthCheck("consumer_groups", "error", f"{type(exc).__name__}: {exc}")
            )

        legacy_messages = 0
        try:
            smembers = getattr(self._redis, "smembers", None)
            if callable(smembers):
                for queue in sorted(queues):
                    for raw_identity in await smembers(
                        self._queue_serializers_key(queue)
                    ):
                        name, version = _decode_serializer_identity(
                            _as_text(raw_identity)
                        )
                        try:
                            self.serializer_registry.resolve(name, version)
                        except SerializerUnavailableError:
                            unavailable.append(f"{name}@{version}")

            raw_keyspace_version = await self._redis.get(self._keyspace_version_key())
            keyspace_version = (
                _as_text(raw_keyspace_version)
                if raw_keyspace_version is not None
                else None
            )
            sampled_keys = await self._sample_message_keys_for_health(
                keyspace_version=keyspace_version
            )
            legacy_messages = await self._inspect_message_serializers_for_health(
                sampled_keys, unavailable
            )
            checks.append(
                HealthCheck(
                    "serializer_registry",
                    "ok" if not unavailable else "error",
                    None
                    if not unavailable
                    else f"unavailable: {', '.join(sorted(set(unavailable)))}",
                )
            )
            checks.append(
                HealthCheck(
                    "legacy_serializer_identity",
                    "warning" if legacy_messages else "ok",
                    f"{legacy_messages} legacy JSON message(s) use the compatible default reader"
                    if legacy_messages
                    else None,
                )
            )
        except Exception as exc:  # noqa: BLE001 - report client failures as diagnostics
            checks.append(
                HealthCheck(
                    "serializer_registry", "error", f"{type(exc).__name__}: {exc}"
                )
            )

        has_unrecoverable = any(
            check.name == "serializer_registry" and check.status == "error"
            for check in checks
        )
        checks.append(
            HealthCheck(
                "unrecoverable_errors",
                "error" if has_unrecoverable else "ok",
                "messages require unavailable serializers"
                if has_unrecoverable
                else None,
            )
        )
        checks.append(
            await self._check_scheduler_health(
                stale_after=stale_after, error_after=error_after
            )
        )
        return HealthReport(
            all(check.status != "error" for check in checks),
            "redis",
            self._namespace,
            tuple(checks),
        )

    async def _check_scheduler_health(
        self, *, stale_after: float, error_after: float | None
    ) -> HealthCheck:
        try:
            hgetall = getattr(self._redis, "hgetall", None)
            raw = (
                await hgetall(self._scheduler_meta_key())
                if callable(hgetall)
                else {}
            )
            if not raw:
                return scheduler_health_check(
                    None, now=None, stale_after=stale_after, error_after=error_after
                )
            text = {_as_text(k): _as_text(v) for k, v in raw.items()}
            last_tick_at = _datetime(float(text["last_tick_at"]))
            if last_tick_at is None:
                raise ValueError("missing last_tick_at")
            heartbeat = SchedulerHeartbeat(
                instance_id=text["instance_id"],
                last_tick_at=last_tick_at,
                duration_seconds=float(text["duration_seconds"]),
                processed_count=int(text["processed_count"]),
            )
            return scheduler_health_check(
                heartbeat,
                now=await self._now(),
                stale_after=stale_after,
                error_after=error_after,
            )
        except Exception as exc:  # noqa: BLE001 - report scheduler metadata errors cleanly
            return HealthCheck("scheduler", "error", f"{type(exc).__name__}: {exc}")

    async def check_consistency(self, queue: str) -> ConsistencyReport:
        """Check Redis state hashes against all derived indexes and Stream state."""

        self._validate_queue(queue)
        await self._redis.ping()
        keys = {
            kind: self._queue_key(queue, kind)
            for kind in (
                "ready",
                "priority",
                "leases",
                "delayed",
                "dlq",
                "eq",
                "stream",
                "cleanup:cancelled",
            )
        }
        ready_ids = {
            _as_text(value) for value in await self._redis.zrange(keys["ready"], 0, -1)
        }
        priority_members_by_id: dict[str, list[str]] = {}
        for raw_member in await self._redis.zrange(keys["priority"], 0, -1):
            member = _as_text(raw_member)
            priority_members_by_id.setdefault(priority_message_id(member), []).append(
                member
            )
        priority_ids = set(priority_members_by_id)
        lease_ids = {
            _as_text(value) for value in await self._redis.zrange(keys["leases"], 0, -1)
        }
        delayed_ids = {
            _as_text(value)
            for value in await self._redis.zrange(keys["delayed"], 0, -1)
        }
        cleanup_cancelled_ids = {
            _as_text(value)
            for value in await self._redis.zrange(keys["cleanup:cancelled"], 0, -1)
        }
        dlq_ids = [
            _as_text(value) for value in await self._redis.lrange(keys["dlq"], 0, -1)
        ]
        eq_ids = [
            _as_text(value) for value in await self._redis.lrange(keys["eq"], 0, -1)
        ]
        stream_entries = await self._redis.xrange(keys["stream"], "-", "+")
        stream_by_id = {
            _as_text(entry_id): _as_text(
                fields.get("message_id", fields.get(b"message_id"))
            )
            for entry_id, fields in stream_entries
        }
        stream_ids = set(stream_by_id.values())
        pending_entry_ids: set[str] = set()
        try:
            pending_entry_ids = await self._scan_pending_entry_ids(keys["stream"])
        except (
            Exception
        ) as exc:  # A missing group is separately reported by health_check().
            logger.debug("could not inspect Redis pending entries", exc_info=exc)

        # Indexes alone are not a source of truth: a message can lose *all* its
        # derived entries.  Include every hash belonging to this queue so that
        # such total-loss corruption is still visible and repairable.
        message_ids = (
            ready_ids
            | priority_ids
            | lease_ids
            | delayed_ids
            | cleanup_cancelled_ids
            | set(dlq_ids)
            | set(eq_ids)
            | stream_ids
        )
        message_fields: dict[str, Any] = {}
        async for raw_key in self._redis.scan_iter(
            match=self._message_key_pattern(queue)
        ):
            fields = await self._redis.hgetall(raw_key)
            message_id = _as_text(raw_key).rsplit(":", 1)[-1]
            message_ids.add(message_id)
            message_fields[message_id] = fields

        issues: list[ConsistencyIssue] = []
        for message_id in sorted(message_ids):
            fields = message_fields.get(message_id)
            if fields is None:
                fields = await self._redis.hgetall(self._message_key(queue, message_id))
            if not fields:
                issues.append(ConsistencyIssue("missing_message", message_id))
                continue
            status = _as_text(fields.get("status", fields.get(b"status")))
            entry_id = _as_text(fields.get("entry_id", fields.get(b"entry_id")))
            expected = {
                "ready": (
                    ("ready_index", ready_ids),
                    ("priority_index", priority_ids),
                    ("stream_entry", stream_ids),
                ),
                "leased": (("lease_index", lease_ids),),
                "delayed": (("delayed_index", delayed_ids),),
                "dead_lettered": (("dlq_entry", set(dlq_ids)),),
                "expired": (("eq_entry", set(eq_ids)),),
            }.get(status, ())
            for name, values in expected:
                if message_id not in values:
                    issues.append(ConsistencyIssue(f"missing_{name}", message_id))
            # The current entry ID, rather than merely any old entry for this
            # message, is the one that may be safely claimed or acknowledged.
            if (
                status == "ready"
                and message_id in stream_ids
                and stream_by_id.get(entry_id) != message_id
            ):
                issues.append(ConsistencyIssue("stale_entry_id", message_id, entry_id))
            if status == "ready" and message_id in priority_ids:
                raw_prio_member = fields.get(
                    "priority_member", fields.get(b"priority_member")
                )
                stored_member = (
                    _as_text(raw_prio_member) if raw_prio_member is not None else ""
                )
                members = priority_members_by_id[message_id]
                if (
                    len(members) != 1
                    or not stored_member
                    or members[0] != stored_member
                ):
                    issues.append(ConsistencyIssue("stale_priority_index", message_id))
            if status != "ready" and message_id in ready_ids:
                issues.append(ConsistencyIssue("orphan_ready_index", message_id))
            if status != "ready" and message_id in priority_ids:
                issues.append(ConsistencyIssue("orphan_priority_index", message_id))
            if status != "leased" and message_id in lease_ids:
                issues.append(ConsistencyIssue("orphan_lease_index", message_id))
            if status != "delayed" and message_id in delayed_ids:
                issues.append(ConsistencyIssue("orphan_delayed_index", message_id))
            if status != "dead_lettered" and message_id in dlq_ids:
                issues.append(ConsistencyIssue("orphan_dlq_entry", message_id))
            if status != "expired" and message_id in eq_ids:
                issues.append(ConsistencyIssue("orphan_eq_entry", message_id))
            if status != "ready" and message_id in stream_ids:
                issues.append(ConsistencyIssue("orphan_stream_entry", message_id))
            raw_cleanup_at = fields.get("cleanup_at", fields.get(b"cleanup_at"))
            has_cleanup_at = raw_cleanup_at is not None and _as_text(raw_cleanup_at) != ""
            if status == "cancelled":
                if has_cleanup_at and message_id not in cleanup_cancelled_ids:
                    issues.append(
                        ConsistencyIssue("missing_cleanup_cancelled_index", message_id)
                    )
                available_raw = fields.get("available_at", fields.get(b"available_at"))
                available_val = (
                    _as_text(available_raw) if available_raw is not None else ""
                )
                has_active_field = bool(entry_id) or (
                    available_val not in ("", "0", "0.0")
                ) or any(
                    fields.get(fname, fields.get(fname.encode())) not in (None, "", b"")
                    for fname in (
                        "consumer_id",
                        "delivery_id",
                        "lease_token",
                        "claimed_at",
                        "lease_until",
                    )
                )
                if has_active_field:
                    issues.append(
                        ConsistencyIssue("cancelled_with_active_state", message_id)
                    )
            if (
                status != "cancelled" or not has_cleanup_at
            ) and message_id in cleanup_cancelled_ids:
                issues.append(
                    ConsistencyIssue("orphan_cleanup_cancelled_index", message_id)
                )
        for name, audit_ids in (
            ("duplicate_dlq_entry", dlq_ids),
            ("duplicate_eq_entry", eq_ids),
        ):
            issues.extend(
                ConsistencyIssue(name, message_id)
                for message_id in set(audit_ids)
                if audit_ids.count(message_id) > 1
            )
        for entry_id in pending_entry_ids:
            pending_message_id = stream_by_id.get(entry_id)
            if pending_message_id is None:
                issues.append(ConsistencyIssue("orphan_pel", detail=entry_id))
                continue
            issues.append(ConsistencyIssue("stale_pel", pending_message_id, entry_id))
        return ConsistencyReport(queue, "redis", self._namespace, tuple(issues))

    async def _scan_pending_entry_ids(self, stream: str) -> set[str]:
        """Read the full PEL with exclusive-ID pagination, never a hidden cap."""

        minimum = "-"
        entry_ids: set[str] = set()
        while True:
            page = await self._redis.xpending_range(
                stream,
                self._group_name(),
                minimum,
                "+",
                self._consistency_pel_page_size,
            )
            if not page:
                return entry_ids
            normalized = [
                _as_text(item.get("message_id", item.get(b"message_id")))
                for item in page
            ]
            entry_ids.update(normalized)
            if len(page) < self._consistency_pel_page_size:
                return entry_ids
            minimum = f"({normalized[-1]}"

    async def repair_consistency(
        self, queue: str, *, dry_run: bool = True
    ) -> RepairReport:
        """Repair only derived Redis indexes; default dry-run never changes Redis."""

        report = await self.check_consistency(queue)
        repairable_names = {
            "missing_ready_index",
            "missing_priority_index",
            "stale_priority_index",
            "missing_stream_entry",
            "stale_entry_id",
            "missing_lease_index",
            "missing_delayed_index",
            "missing_dlq_entry",
            "missing_eq_entry",
            "orphan_ready_index",
            "orphan_priority_index",
            "orphan_lease_index",
            "orphan_delayed_index",
            "orphan_dlq_entry",
            "orphan_eq_entry",
            "orphan_stream_entry",
            "missing_cleanup_cancelled_index",
            "orphan_cleanup_cancelled_index",
            "cancelled_with_active_state",
            "duplicate_dlq_entry",
            "duplicate_eq_entry",
            "stale_pel",
            "orphan_pel",
        }
        repairable = tuple(
            issue for issue in report.issues if issue.name in repairable_names
        )
        if dry_run:
            return RepairReport(queue, "redis", self._namespace, True, repairable)
        for issue in repairable:
            if issue.name == "orphan_pel" and issue.detail:
                await self._redis.xack(
                    self._queue_key(queue, "stream"), self._group_name(), issue.detail
                )
                continue
            if issue.name == "stale_pel" and issue.detail:
                await self._redis.xack(
                    self._queue_key(queue, "stream"), self._group_name(), issue.detail
                )
                continue
            if issue.message_id is None:
                continue
            message_key = self._message_key(queue, issue.message_id)
            if issue.name == "missing_ready_index":
                await self._redis.zadd(
                    self._queue_key(queue, "ready"),
                    {issue.message_id: _timestamp(await self._now())},
                )
            elif issue.name in {"missing_priority_index", "stale_priority_index"}:
                fields = await self._redis.hgetall(message_key)
                if _as_text(fields.get("status", fields.get(b"status"))) != "ready":
                    continue
                await self._remove_priority_entries_for_message(queue, issue.message_id)
                raw_prio = fields.get("priority", fields.get(b"priority"))
                priority = (
                    int(_as_text(raw_prio))
                    if raw_prio not in (None, "", b"")
                    else 0
                )
                raw_created = fields.get("created_at", fields.get(b"created_at"))
                created_at = (
                    datetime.fromtimestamp(float(_as_text(raw_created)), tz=timezone.utc)
                    if raw_created not in (None, "", b"")
                    else await self._now()
                )
                expected_prefix = f"{priority_sort_key(priority, created_at)}:"
                raw_member = fields.get(
                    "priority_member", fields.get(b"priority_member")
                )
                stored_member = (
                    _as_text(raw_member) if raw_member is not None else ""
                )
                if (
                    stored_member.startswith(expected_prefix)
                    and priority_message_id(stored_member) == issue.message_id
                ):
                    prio_member = stored_member
                else:
                    seq = int(
                        await self._redis.hincrby(
                            self._queue_key(queue, "meta"), "priority_seq", 1
                        )
                    )
                    prio_member = f"{expected_prefix}{seq:016d}:{issue.message_id}"
                    await self._redis.hset(
                        message_key,
                        mapping={
                            "priority": str(priority),
                            "priority_member": prio_member,
                        },
                    )
                await self._redis.zadd(
                    self._queue_key(queue, "priority"), {prio_member: 0.0}
                )
            elif issue.name in {"missing_stream_entry", "stale_entry_id"}:
                fields = await self._redis.hgetall(message_key)
                # A leased message without its PEL is deliberately not rebuilt:
                # fabricating a stream entry would invalidate its active lease.
                if _as_text(fields.get("status", fields.get(b"status"))) != "ready":
                    continue
                if issue.name == "stale_entry_id":
                    await self._remove_stream_entries_for_message(
                        queue, issue.message_id
                    )
                entry_id = await self._redis.xadd(
                    self._queue_key(queue, "stream"),
                    {"message_id": issue.message_id, "envelope": fields["envelope"]},
                )
                await self._redis.hset(message_key, mapping={"entry_id": entry_id})
            elif issue.name == "missing_lease_index":
                fields = await self._redis.hgetall(message_key)
                await self._redis.zadd(
                    self._queue_key(queue, "leases"),
                    {issue.message_id: float(fields.get("lease_until", 0))},
                )
            elif issue.name == "missing_delayed_index":
                fields = await self._redis.hgetall(message_key)
                await self._redis.zadd(
                    self._queue_key(queue, "delayed"),
                    {issue.message_id: float(fields.get("available_at", 0))},
                )
            elif issue.name == "missing_dlq_entry":
                await self._redis.lpush(self._queue_key(queue, "dlq"), issue.message_id)
            elif issue.name == "missing_eq_entry":
                await self._redis.lpush(self._queue_key(queue, "eq"), issue.message_id)
            elif issue.name == "orphan_priority_index":
                await self._remove_priority_entries_for_message(queue, issue.message_id)
            elif issue.name.startswith("orphan_ready"):
                await self._redis.zrem(
                    self._queue_key(queue, "ready"), issue.message_id
                )
            elif issue.name.startswith("orphan_lease"):
                await self._redis.zrem(
                    self._queue_key(queue, "leases"), issue.message_id
                )
            elif issue.name.startswith("orphan_delayed"):
                await self._redis.zrem(
                    self._queue_key(queue, "delayed"), issue.message_id
                )
            elif (
                issue.name.startswith("orphan_dlq")
                or issue.name == "duplicate_dlq_entry"
            ):
                await self._redis.lrem(
                    self._queue_key(queue, "dlq"), 0, issue.message_id
                )
                fields = await self._redis.hgetall(message_key)
                if (
                    _as_text(fields.get("status", fields.get(b"status")))
                    == "dead_lettered"
                ):
                    await self._redis.lpush(
                        self._queue_key(queue, "dlq"), issue.message_id
                    )
            elif (
                issue.name.startswith("orphan_eq") or issue.name == "duplicate_eq_entry"
            ):
                await self._redis.lrem(
                    self._queue_key(queue, "eq"), 0, issue.message_id
                )
                fields = await self._redis.hgetall(message_key)
                if _as_text(fields.get("status", fields.get(b"status"))) == "expired":
                    await self._redis.lpush(
                        self._queue_key(queue, "eq"), issue.message_id
                    )
            elif issue.name == "missing_cleanup_cancelled_index":
                fields = await self._redis.hgetall(message_key)
                raw_cleanup_at = fields.get("cleanup_at", fields.get(b"cleanup_at"))
                if raw_cleanup_at is not None and _as_text(raw_cleanup_at) != "":
                    await self._redis.zadd(
                        self._queue_key(queue, "cleanup:cancelled"),
                        {issue.message_id: float(_as_text(raw_cleanup_at))},
                    )
            elif issue.name == "orphan_cleanup_cancelled_index":
                await self._redis.zrem(
                    self._queue_key(queue, "cleanup:cancelled"), issue.message_id
                )
            elif issue.name == "orphan_stream_entry":
                await self._remove_stream_entries_for_message(queue, issue.message_id)
                fields = await self._redis.hgetall(message_key)
                if fields and _as_text(fields.get("status", fields.get(b"status"))) != "ready":
                    await self._redis.hset(message_key, mapping={"entry_id": ""})
            elif issue.name == "cancelled_with_active_state":
                fields = await self._redis.hgetall(message_key)
                if _as_text(fields.get("status", fields.get(b"status"))) == "cancelled":
                    await self._redis.hdel(
                        message_key,
                        "consumer_id",
                        "delivery_id",
                        "lease_token",
                        "claimed_at",
                        "lease_until",
                    )
                    await self._redis.hset(
                        message_key, mapping={"entry_id": "", "available_at": ""}
                    )
        return RepairReport(queue, "redis", self._namespace, False, repairable)

    async def _remove_stream_entries_for_message(
        self, queue: str, message_id: str
    ) -> None:
        """Ack and delete every Stream entry referencing ``message_id``."""

        stream = self._queue_key(queue, "stream")
        entries = await self._redis.xrange(stream, "-", "+")
        stale_ids = [
            entry_id
            for entry_id, entry_fields in entries
            if _as_text(
                entry_fields.get("message_id", entry_fields.get(b"message_id"))
            )
            == message_id
        ]
        if stale_ids:
            await self._redis.xack(stream, self._group_name(), *stale_ids)
            await self._redis.xdel(stream, *stale_ids)

    async def _remove_priority_entries_for_message(
        self, queue: str, message_id: str
    ) -> None:
        """Remove all priority-index members belonging to ``message_id``."""

        priority_key = self._queue_key(queue, "priority")
        members = [
            _as_text(raw_member)
            for raw_member in await self._redis.zrange(priority_key, 0, -1)
        ]
        stale = [m for m in members if priority_message_id(m) == message_id]
        if stale:
            await self._redis.zrem(priority_key, *stale)

    async def migrate_keyspace(
        self, *, dry_run: bool = True, target_version: str | None = None
    ) -> KeyspaceMigrationReport:
        """Move legacy/standalone keys into target keyspace (v2 or Cluster v3).

        Operators must stop producers, consumers, and schedulers before applying
        this explicit, resumable migration. A source key is removed only after
        its replacement is present and conflict checks pass.
        """
        return await migrate_redis_keyspace(
            self, dry_run=dry_run, target_version=target_version
        )

    async def cleanup_deprecated_keys(self, *, dry_run: bool = True) -> tuple[str, ...]:
        """List or remove the documented pre-v0.5 legacy key prefixes."""

        await self.start()
        keys: list[str] = []
        for pattern in (f"{self._namespace}:legacy:*", f"{self._namespace}:v0:*"):
            async for key in self._redis.scan_iter(match=pattern):
                keys.append(_as_text(key))
        selected = tuple(sorted(set(keys)))
        if selected and not dry_run:
            await self._redis.unlink(*selected)
        return selected


def _as_text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _encode_serializer_identity(name: str, version: str) -> str:
    return json.dumps([name, version])


def _decode_serializer_identity(value: str) -> tuple[str, str]:
    if value.startswith("["):
        parsed = json.loads(value)
        if isinstance(parsed, list) and len(parsed) == 2:
            return str(parsed[0]), str(parsed[1])
    name, _, version = value.rpartition("@")
    return (name, version) if name else (value, "")


# Compatibility exports; implementations belong to submission.redis.
RedisSubmissionStore = _SubmissionRedisSubmissionStore
RedisStringDedupSubmissionStore = _SubmissionRedisStringDedupSubmissionStore
