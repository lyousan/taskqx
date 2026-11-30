"""面向本地开发与 CI 的 SQLite Taskqx backend。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, TypeVar, overload

import aiosqlite

from ..capabilities import BackendCapabilities, SubmissionCapabilities
from ..config import (
    AutoCleanupConfig,
    QueueConfig,
    resolve_inline_maintenance_enabled,
    resolve_inline_maintenance_interval_seconds,
    validate_inline_maintenance_options,
)
from ..consistency import ConsistencyIssue, ConsistencyReport, RepairReport
from ..errors import BrokerClosedError, SerializerUnavailableError, ValidationError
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
from ..payloads import PAYLOAD_UNSET, reconstruct_payload
from ..retry import RetryPolicy
from ..scheduler import BackendScheduler
from ..serialization import JsonSerializer, Serializer, SerializerRegistry
from ..submission import (
    PreparedSubmission,
    SubmissionObserver,
    SubmissionRouter,
    SubmissionService,
)
from ..submission.base import (
    ValidatedSubmissionParameters,
    validate_submission_request,
)
from ..submission.sqlite import SQLiteSubmissionStore as _SQLiteSubmissionStore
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
)
from ..worker import Handler, QueueSchedulingPolicy, QueueTarget, TaskWorker
from ._time import datetime_from_timestamp as _datetime
from ._time import new_id as _new_id
from ._time import timestamp as _timestamp
from .sqlite_admin import SQLiteAdmin as _SQLiteAdmin
from .sqlite_components import SQLiteConsumer, SQLiteDelivery
from .sqlite_maintenance import MaintenanceEvent as _MaintenanceEvent
from .sqlite_maintenance import SQLiteMaintenance
from .sqlite_migrations import CURRENT_SQLITE_SCHEMA_VERSION, apply_sqlite_migrations
from .sqlite_state_machine import SQLiteStateMachine

BrokerT = TypeVar("BrokerT", bound="SQLiteBroker")
logger = logging.getLogger(__name__)

_PRIORITY_UNSET: Any = object()
_RATE_LIMIT_KEY_UNSET: Any = object()

_SQLITE_SCHEMA_VERSION = str(CURRENT_SQLITE_SCHEMA_VERSION)
_REQUIRED_SQLITE_INDEXES = frozenset(
    {
        "idx_messages_claim",
        "idx_messages_lease",
        "idx_messages_expiry",
    }
)


class SQLiteBroker:
    """SQLite 上的完整 v0.1 生命周期实现。

    此实现使用单进程异步锁串行化同一连接上的事务，因此非常适合本地
    脚本、测试和 CI；它不定位为高吞吐量的分布式生产消息系统。
    """

    capabilities = BackendCapabilities(
        distributed_consumers=False,
        high_throughput=False,
        batch_submit=True,
        batch_atomic=True,
        priority=True,
        paginated_observation=True,
        stable_pagination_cursors=True,
        message_status_filter=True,
        rate_limit=True,
        max_concurrency=True,
    )

    def __init__(
        self,
        database: str | Path = ":memory:",
        *,
        default_max_attempts: int = 3,
        default_dedup_ttl: timedelta | None = None,
        serializer: Serializer | None = None,
        serializer_registry: SerializerRegistry | None = None,
        clock: Callable[[], datetime] = utc_now,
        id_factory: Callable[[], str] = _new_id,
        middleware: Middleware | None = None,
        metrics: MetricsSink | None = None,
        submission_store: Any | None = None,
        submission_stores: Mapping[str, Any] | None = None,
        queue_submission_profiles: Mapping[str, str] | None = None,
        queues: Mapping[str, QueueConfig] | None = None,
        default_ack_tombstone_ttl: timedelta = timedelta(minutes=5),
        auto_cleanup: AutoCleanupConfig | None = None,
        event_sink: EventSink | None = None,
        events: EventSink | None = None,
        allow_legacy_names: bool = False,
        scheduler_stale_after: float | timedelta = DEFAULT_SCHEDULER_STALE_AFTER,
        scheduler_error_after: float | timedelta | None = None,
        inline_maintenance: bool = True,
        inline_maintenance_interval: float | timedelta = timedelta(0),
    ) -> None:
        if (
            isinstance(default_max_attempts, bool)
            or not isinstance(default_max_attempts, int)
            or default_max_attempts < 1
        ):
            raise ValidationError("default_max_attempts 必须大于等于 1")
        if (
            not isinstance(default_ack_tombstone_ttl, timedelta)
            or default_ack_tombstone_ttl.total_seconds() <= 0
        ):
            raise ValidationError("default_ack_tombstone_ttl 必须为正数 timedelta")
        if auto_cleanup is not None and not isinstance(auto_cleanup, AutoCleanupConfig):
            raise ValidationError("auto_cleanup 必须是 AutoCleanupConfig 或 None")
        inline_interval_seconds = validate_inline_maintenance_options(
            inline_maintenance, inline_maintenance_interval
        )
        self._default_inline_maintenance = inline_maintenance
        self._default_inline_maintenance_interval = inline_interval_seconds
        (
            self._scheduler_stale_after,
            self._scheduler_error_after,
        ) = resolve_scheduler_thresholds(
            default_stale_after=DEFAULT_SCHEDULER_STALE_AFTER.total_seconds(),
            default_error_after=None,
            stale_after=scheduler_stale_after,
            error_after=scheduler_error_after,
        )
        self._database = str(database)
        self._connection: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()
        self._start_lock = asyncio.Lock()
        self._clock, self._id_factory = clock, id_factory
        self._allow_legacy_names = allow_legacy_names
        self._default_max_attempts = default_max_attempts
        self._default_dedup_ttl = default_dedup_ttl
        self._default_ack_tombstone_ttl = default_ack_tombstone_ttl
        self._default_auto_cleanup = auto_cleanup or AutoCleanupConfig()
        self._default_queue_config = QueueConfig(
            max_attempts=default_max_attempts, default_dedup_ttl=default_dedup_ttl
        )
        self._queues = dict(queues or {})
        for queue, config in self._queues.items():
            validate_persistent_name(
                queue, label="queue", allow_legacy=self._allow_legacy_names
            )
            if not isinstance(config, QueueConfig):
                raise ValidationError("queues 的值必须是 QueueConfig")
        self._serializer = serializer or JsonSerializer()
        self.serializer_registry = serializer_registry or SerializerRegistry(
            [self._serializer]
        )
        self.middleware = middleware or Middleware()
        self.metrics = metrics
        if event_sink is not None and events is not None:
            raise ValidationError("event_sink 与 events 不能同时配置")
        self.event_sink = event_sink or events
        self._configure_submission_stores(
            submission_store, submission_stores, queue_submission_profiles
        )
        self._submission_observer = SubmissionObserver(
            backend="sqlite",
            middleware=self.middleware,
            metrics=self.metrics,
            event_sink=self.event_sink,
            serializer=self._serializer,
        )
        self._submission_service = SubmissionService(
            self, self._prepare_submission, validate=self._validate_submission
        )
        self._maintenance = SQLiteMaintenance(self)
        self._state_machine = SQLiteStateMachine(self)
        self._closed = False
        self.admin = _SQLiteAdmin(self)

    async def _initialize(self) -> None:
        """建立 schema；所有可变投递信息均与不可变 envelope 分开存储。"""

        assert self._connection is not None
        await self._connection.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS messages (
                id TEXT PRIMARY KEY, queue TEXT NOT NULL, envelope BLOB NOT NULL,
                serializer_name TEXT NOT NULL DEFAULT 'json', serializer_version TEXT NOT NULL DEFAULT '1',
                status TEXT NOT NULL, attempt INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
                created_at REAL NOT NULL, available_at REAL, expires_at REAL, consumer_id TEXT,
                delivery_id TEXT, lease_token TEXT, claimed_at REAL, lease_until REAL,
                last_action TEXT, last_reason TEXT, acked_at REAL, retention_until REAL,
                cleanup_at REAL, workflow_id TEXT, parent_id TEXT,
                payload_pruned INTEGER NOT NULL DEFAULT 0,
                priority INTEGER NOT NULL DEFAULT 0,
                rate_limit_key TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_messages_lease ON messages(status, lease_until);
            CREATE INDEX IF NOT EXISTS idx_messages_expiry ON messages(status, expires_at);
            CREATE TABLE IF NOT EXISTS dedup_records (
                scope TEXT NOT NULL, dedup_key TEXT NOT NULL, message_id TEXT NOT NULL,
                expires_at REAL NOT NULL, PRIMARY KEY(scope, dedup_key)
            );
            CREATE TABLE IF NOT EXISTS dead_letters (
                message_id TEXT PRIMARY KEY, queue TEXT NOT NULL, attempt INTEGER NOT NULL,
                reason TEXT, source TEXT NOT NULL, failed_at REAL NOT NULL,
                error_type TEXT, traceback TEXT
            );
            CREATE TABLE IF NOT EXISTS expired_messages (
                message_id TEXT PRIMARY KEY, queue TEXT NOT NULL, attempt INTEGER NOT NULL,
                status_at_expiry TEXT NOT NULL, expired_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS queue_counters (
                queue TEXT PRIMARY KEY, submitted_total INTEGER NOT NULL DEFAULT 0,
                acked_total INTEGER NOT NULL DEFAULT 0, retried_total INTEGER NOT NULL DEFAULT 0,
                reclaimed_total INTEGER NOT NULL DEFAULT 0, dead_lettered_total INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS taskqx_schema (
                key TEXT PRIMARY KEY, value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS scheduler_heartbeats (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                instance_id TEXT NOT NULL,
                last_tick_at REAL NOT NULL,
                duration_seconds REAL NOT NULL,
                processed_count INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS queue_controls (
                queue TEXT PRIMARY KEY,
                paused INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS queue_rate_limits (
                queue TEXT NOT NULL,
                limit_key TEXT NOT NULL,
                tokens REAL NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (queue, limit_key)
            );
        """)
        columns = {
            row[1]
            for row in await (
                await self._connection.execute("PRAGMA table_info(messages)")
            ).fetchall()
        }
        if "serializer_name" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN serializer_name TEXT NOT NULL DEFAULT 'json'"
            )
        if "serializer_version" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN serializer_version TEXT NOT NULL DEFAULT '1'"
            )
        if "last_delivery_id" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN last_delivery_id TEXT"
            )
        if "last_consumer_id" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN last_consumer_id TEXT"
            )
        if "available_at" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN available_at REAL"
            )
        if "acked_at" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN acked_at REAL"
            )
        if "retention_until" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN retention_until REAL"
            )
        if "cleanup_at" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN cleanup_at REAL"
            )
        if "workflow_id" not in columns:
            await self._connection.execute("ALTER TABLE messages ADD COLUMN workflow_id TEXT")
        if "parent_id" not in columns:
            await self._connection.execute("ALTER TABLE messages ADD COLUMN parent_id TEXT")
        if "payload_pruned" not in columns:
            await self._connection.execute(
                "ALTER TABLE messages ADD COLUMN payload_pruned INTEGER NOT NULL DEFAULT 0"
            )
        await self._connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_retention "
            "ON messages(queue, status, retention_until)"
        )
        await self._connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_cleanup "
            "ON messages(queue, status, cleanup_at)"
        )
        await self._connection.commit()
        await apply_sqlite_migrations(self._connection)

    async def start(self) -> None:
        """提供与远程 backend 一致的显式生命周期入口。"""

        self._ensure_open()
        if self._connection is None:
            async with self._start_lock:
                if self._connection is None:
                    connection = await aiosqlite.connect(
                        self._database, isolation_level=None
                    )
                    connection.row_factory = aiosqlite.Row
                    self._connection = connection
                    await self._initialize()

    async def close(self) -> None:
        """关闭 SQLite 连接；关闭后不再允许任何操作。"""

        if not self._closed:
            async with self._lock:
                if self._connection is not None:
                    await self._connection.close()
                self._closed = True

    async def __aenter__(self: BrokerT) -> BrokerT:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def _ensure_open(self) -> None:
        if self._closed:
            raise BrokerClosedError("broker 已关闭")

    @asynccontextmanager
    async def _read_connection(self) -> AsyncIterator[aiosqlite.Connection]:
        """Yield an existing connection or a transient SQLite read-only connection."""

        self._ensure_open()
        if self._connection is not None:
            async with self._lock:
                yield self._connection
            return
        if self._database == ":memory:":
            raise ValidationError("未启动的内存 SQLite broker 没有可观察的持久化数据")
        database_uri = f"{Path(self._database).resolve().as_uri()}?mode=ro"
        connection = await aiosqlite.connect(
            database_uri, uri=True, isolation_level=None
        )
        connection.row_factory = aiosqlite.Row
        try:
            yield connection
        finally:
            await connection.close()

    def _now(self) -> datetime:
        value = self._clock()
        if value.tzinfo is None:
            raise ValidationError("注入的时钟必须返回带时区的时间")
        return value.astimezone(timezone.utc)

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

    def _inline_maintenance_enabled(self, queue: str) -> bool:
        return resolve_inline_maintenance_enabled(
            self._queue_config(queue), default=self._default_inline_maintenance
        )

    def _inline_maintenance_interval_seconds(self, queue: str) -> float:
        return resolve_inline_maintenance_interval_seconds(
            self._queue_config(queue),
            default_seconds=self._default_inline_maintenance_interval,
        )

    def _configure_submission_stores(
        self,
        submission_store: Any | None,
        submission_stores: Mapping[str, Any] | None,
        queue_submission_profiles: Mapping[str, str] | None,
    ) -> None:
        self._submission_router = SubmissionRouter(
            self,
            default_store=_SQLiteSubmissionStore(self),
            submission_store=submission_store,
            submission_stores=submission_stores,
            queue_submission_profiles=queue_submission_profiles,
        )
        self._submission_stores = self._submission_router.stores
        self._queue_submission_profiles = self._submission_router.profiles
        self.submission_store = self._submission_router.default

    def submission_capabilities(self, queue: str) -> SubmissionCapabilities:
        """返回该 queue 实际路由到的 SubmissionStore 能力声明。"""
        self._validate_queue(queue)
        profile = self._submission_router.profile_for(queue)
        return (
            self.submission_store.capabilities
            if profile == "default"
            else self._submission_router.capabilities(queue)
        )

    def _submission_store_for(self, queue: str) -> Any:
        return (
            self.submission_store
            if self._submission_router.profile_for(queue) == "default"
            else self._submission_router.for_queue(queue)
        )

    def _message_json(self, message: TaskMessage) -> bytes:
        return self._serializer.dumps(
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

    def _decode_message(
        self,
        envelope: bytes,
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
        data = decoder.loads(envelope)
        return TaskMessage(
            id=data["id"],
            queue=data["queue"],
            payload=data["payload"],
            metadata=data["metadata"],
            dedup_key=data["dedup_key"],
            dedup_scope=data["dedup_scope"],
            workflow_id=data["workflow_id"],
            parent_id=data["parent_id"],
            created_at=_datetime(data["created_at"]) or utc_now(),
            available_at=_datetime(data.get("available_at")),
            expires_at=_datetime(data["expires_at"]),
            max_attempts=data["max_attempts"],
            payload_schema_name=data.get("payload_schema_name"),
            payload_schema_version=data.get("payload_schema_version"),
            priority=data.get("priority", 0),
            rate_limit_key=data.get("rate_limit_key"),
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

    def _validate_submission(
        self, request: SubmitRequest
    ) -> ValidatedSubmissionParameters:
        self._ensure_open()
        return validate_submission_request(
            request,
            validate_queue=self._validate_queue,
            queue_config=self._queue_config,
            has_queue_config=request.queue in self._queues,
            default_dedup_ttl=self._default_dedup_ttl,
            serializer=self._serializer,
            ensure_store=self._submission_store_for,
        )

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
        """校验请求、生成 ID 并序列化；不在此处执行持久化。"""
        validated = self._validate_submission(
            SubmitRequest(
                queue=queue,
                payload=payload,
                metadata=metadata,
                dedup_key=dedup_key,
                dedup_scope=dedup_scope,
                dedup_ttl=dedup_ttl,
                expires_at=expires_at,
                max_attempts=max_attempts,
                workflow_id=workflow_id,
                parent_id=parent_id,
                delay=delay,
                payload_type=payload_type,
                payload_schema_name=payload_schema_name,
                payload_schema_version=payload_schema_version,
                priority=priority,
                rate_limit_key=rate_limit_key,
            )
        )
        now = self._now()
        available_at = now + delay if delay and delay.total_seconds() > 0 else None
        if expires_at is not None and _timestamp(expires_at) <= _timestamp(now):
            # 已过期消息仍可审计，但不应先作为 READY 出现。
            initial_status = MessageStatus.EXPIRED
        elif available_at is not None:
            initial_status = MessageStatus.DELAYED
        else:
            initial_status = MessageStatus.READY
        message = TaskMessage(
            self._id_factory(),
            queue,
            validated.encoded_payload,
            metadata or {},
            dedup_key,
            dedup_scope,
            workflow_id,
            parent_id,
            now,
            expires_at,
            validated.max_attempts,
            available_at,
            validated.schema_name,
            validated.schema_version,
            validated.priority,
            validated.rate_limit_key,
        )
        envelope = self._message_json(message)
        prepared = PreparedSubmission(
            message.id,
            queue,
            envelope,
            initial_status.value,
            now,
            int(_timestamp(expires_at) * 1000) if expires_at else None,
            dedup_scope,
            dedup_key,
            int(validated.dedup_ttl.total_seconds() * 1000)
            if validated.dedup_ttl
            else None,
            validated.max_attempts,
            self._serializer.name,
            self._serializer.version,
            int(_timestamp(available_at) * 1000) if available_at else None,
            workflow_id=message.workflow_id,
            parent_id=message.parent_id,
            max_queue_size=validated.config.max_queue_size,
            priority=validated.priority,
            rate_limit_key=validated.rate_limit_key,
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
        """在持久化成功后发出统一的提交观测事件。"""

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
        # Validate metadata and the complete envelope before the replay transaction starts.
        self._message_json(replayed)
        return replayed

    def consumer(
        self,
        queue: str,
        *,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
    ) -> SQLiteConsumer:
        """创建一个显式 ACK 的异步消费者。"""

        self._ensure_open()
        self._validate_queue(queue)
        selected = options or ConsumerOptions(
            lease_seconds=self._queue_config(queue).lease.total_seconds()
        )
        if (
            selected.lease_seconds <= 0
            or selected.poll_interval < 0
            or selected.concurrency < 1
        ):
            raise ValidationError("消费者参数必须有效")
        return SQLiteConsumer(self, queue, consumer_id or self._id_factory(), selected)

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
        await self.start()
        now = self._now()
        async with self._lock:
            assert self._connection is not None
            await self._connection.execute(
                "INSERT INTO scheduler_heartbeats "
                "(id, instance_id, last_tick_at, duration_seconds, processed_count) "
                "VALUES (1, ?, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET "
                "instance_id=excluded.instance_id, "
                "last_tick_at=excluded.last_tick_at, "
                "duration_seconds=excluded.duration_seconds, "
                "processed_count=excluded.processed_count",
                (
                    instance_id,
                    _timestamp(now),
                    float(duration_seconds),
                    int(processed_count),
                ),
            )
            await self._connection.commit()

    async def _scheduler_queues(self) -> tuple[str, ...]:
        """Discover every queue with persisted message state."""

        self._ensure_open()
        await self.start()
        async with self._lock:
            assert self._connection is not None
            rows = await (
                await self._connection.execute(
                    "SELECT DISTINCT queue FROM messages ORDER BY queue"
                )
            ).fetchall()
        return tuple(row["queue"] for row in rows)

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
        """运行 Worker，直到调用方取消任务、收到停机信号或调用 Worker.close()。"""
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
    ) -> SQLiteDelivery | None:
        return await self._state_machine.claim(queue, consumer_id, lease_seconds)

    async def _counter(self, cursor: aiosqlite.Cursor, queue: str, column: str) -> None:
        await self._state_machine.counter(cursor, queue, column)

    async def _dead_letter(
        self,
        cursor: aiosqlite.Cursor,
        row: aiosqlite.Row,
        now: datetime,
        source: str,
        reason: str | None,
        error: BaseException | None = None,
        *,
        last_action: str | None = None,
    ) -> None:
        await self._state_machine.dead_letter(
            cursor, row, now, source, reason, error, last_action=last_action
        )

    async def _expire(
        self,
        cursor: aiosqlite.Cursor,
        message_id: str,
        now: datetime,
        old_status: MessageStatus,
        attempt: int,
    ) -> None:
        await self._state_machine.expire(cursor, message_id, now, old_status, attempt)

    def _maintenance_event(
        self,
        row: aiosqlite.Row,
        name: str,
        status: str,
        *,
        reason: str | None = None,
        error_type: str | None = None,
        metric_name: str | None = None,
    ) -> _MaintenanceEvent:
        return self._maintenance.event(
            row,
            name,
            status,
            reason=reason,
            error_type=error_type,
            metric_name=metric_name,
        )

    async def _emit_maintenance_events(self, events: list[_MaintenanceEvent]) -> None:
        await self._maintenance.emit(events)

    async def _maintain(
        self,
        cursor: aiosqlite.Cursor,
        now: datetime,
        queue: str | None = None,
        *,
        inline: bool = False,
    ) -> tuple[int, list[_MaintenanceEvent]]:
        return await self._maintenance.maintain(cursor, now, queue, inline=inline)

    async def maintain(self, queue: str | None = None) -> int:
        """按需运行维护；生产部署可周期性调用此方法。"""

        return await self._maintenance.run(queue)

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

    async def _set_queue_paused(self, queue: str, *, paused: bool) -> bool:
        self._ensure_open()
        self._validate_queue(queue)
        await self.start()
        now = self._now()
        target = 1 if paused else 0
        async with self._lock:
            assert self._connection is not None
            cursor = await self._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                row = await (
                    await cursor.execute(
                        "SELECT paused FROM queue_controls WHERE queue=?",
                        (queue,),
                    )
                ).fetchone()
                was_paused = row is not None and int(row[0]) == 1
                await cursor.execute(
                    "INSERT INTO queue_controls(queue, paused, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(queue) DO UPDATE SET paused=excluded.paused, updated_at=excluded.updated_at",
                    (queue, target, _timestamp(now)),
                )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        return was_paused != paused

    async def pause_queue(self, queue: str) -> None:
        """持久化暂停指定队列；不再领取新消息，已投递与新提交不受影响。"""
        if await self._set_queue_paused(queue, paused=True):
            await queue_event(
                self.middleware,
                "queue_paused",
                queue,
                status="paused",
                backend="sqlite",
                event_sink=self.event_sink,
            )

    async def resume_queue(self, queue: str) -> None:
        """恢复已暂停的队列，使待处理消息立即重新可被消费。"""
        if await self._set_queue_paused(queue, paused=False):
            await queue_event(
                self.middleware,
                "queue_resumed",
                queue,
                status="active",
                backend="sqlite",
                event_sink=self.event_sink,
            )

    async def is_queue_paused(self, queue: str) -> bool:
        """读取持久化队列暂停状态。"""
        self._ensure_open()
        self._validate_queue(queue)
        await self.start()
        async with self._lock:
            assert self._connection is not None
            return await self._is_queue_paused_in_connection(self._connection, queue)

    async def _is_queue_paused_in_connection(
        self, connection: aiosqlite.Connection, queue: str
    ) -> bool:
        table_row = await (
            await connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='queue_controls'"
            )
        ).fetchone()
        if table_row is None:
            return False
        row = await (
            await connection.execute(
                "SELECT paused FROM queue_controls WHERE queue=?",
                (queue,),
            )
        ).fetchone()
        return row is not None and int(row[0]) == 1

    async def _finish(
        self,
        delivery: SQLiteDelivery,
        action: str,
        reason: str | None = None,
        error: BaseException | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome:
        return await self._state_machine.finish(
            delivery, action, reason, error, delay, max_attempts
        )

    async def _extend(
        self, delivery: SQLiteDelivery, seconds: float | None
    ) -> datetime:
        return await self._state_machine.extend(delivery, seconds)

    async def _queue_stats(
        self, connection: aiosqlite.Connection, queue: str
    ) -> QueueStats:
        cursor = await connection.cursor()

        async def count(status: MessageStatus) -> int:
            row = await (
                await cursor.execute(
                    "SELECT COUNT(*) FROM messages WHERE queue=? AND status=?",
                    (queue, status.value),
                )
            ).fetchone()
            assert row is not None
            return row[0]

        earliest_row = await (
            await cursor.execute(
                "SELECT MIN(created_at) FROM messages WHERE queue=? AND status=?",
                (queue, MessageStatus.READY.value),
            )
        ).fetchone()
        assert earliest_row is not None
        counters = await (
            await cursor.execute("SELECT * FROM queue_counters WHERE queue=?", (queue,))
        ).fetchone()
        values = counters or {
            name: 0
            for name in (
                "submitted_total",
                "acked_total",
                "retried_total",
                "reclaimed_total",
                "dead_lettered_total",
            )
        }
        dead_row = await (
            await cursor.execute(
                "SELECT COUNT(*) FROM dead_letters WHERE queue=?", (queue,)
            )
        ).fetchone()
        expired_row = await (
            await cursor.execute(
                "SELECT COUNT(*) FROM expired_messages WHERE queue=?", (queue,)
            )
        ).fetchone()
        assert dead_row is not None and expired_row is not None
        ready, leased, delayed, paused = (
            await count(MessageStatus.READY),
            await count(MessageStatus.LEASED),
            await count(MessageStatus.DELAYED),
            await self._is_queue_paused_in_connection(connection, queue),
        )
        return QueueStats(
            queue,
            ready,
            leased,
            dead_row[0],
            expired_row[0],
            _datetime(earliest_row[0]),
            values["submitted_total"],
            values["acked_total"],
            values["retried_total"],
            values["reclaimed_total"],
            values["dead_lettered_total"],
            delayed,
            paused=paused,
        )

    async def inspect(self, queue: str) -> QueueStats:
        """返回在一次锁定快照中读取到的队列统计。"""

        self._ensure_open()
        await self.start()
        await self.maintain(queue)
        async with self._lock:
            assert self._connection is not None
            stats = await self._queue_stats(self._connection, queue)
        await metric(self.metrics, "queue_ready", float(stats.ready), queue=queue)
        await metric(self.metrics, "queue_leased", float(stats.leased), queue=queue)
        await metric(self.metrics, "queue_delayed", float(stats.delayed), queue=queue)
        return stats

    async def inspect_message(self, message_id: str) -> TaskMessage | None:
        """按稳定 message ID 查询原始业务消息，不改变其状态。"""
        await self.start()
        async with self._lock:
            assert self._connection is not None
            row = await (
                await self._connection.execute(
                    "SELECT envelope, serializer_name, serializer_version FROM messages WHERE id=?",
                    (message_id,),
                )
            ).fetchone()
        return (
            None
            if row is None or not row["envelope"]
            else self._decode_message(
                row["envelope"], row["serializer_name"], row["serializer_version"]
            )
        )

    async def observe_queue(self, queue: str) -> QueueStats:
        """Read a queue snapshot without maintenance, migrations, or metrics emission."""

        self._validate_queue(queue)
        async with self._read_connection() as connection:
            return await self._queue_stats(connection, queue)

    async def observe_message(self, message_id: str) -> TaskMessage | None:
        """Read one message without opening or migrating a SQLite database."""

        async with self._read_connection() as connection:
            row = await (
                await connection.execute(
                    "SELECT envelope, serializer_name, serializer_version FROM messages WHERE id=?",
                    (message_id,),
                )
            ).fetchone()
        return (
            None
            if row is None or not row["envelope"]
            else self._decode_message(
                row["envelope"], row["serializer_name"], row["serializer_version"]
            )
        )

    async def list_queues(
        self, *, cursor: str | None = None, limit: int = 100
    ) -> Page[QueueStats]:
        """List persisted queues with a stable lexicographic cursor."""

        limit = validate_page_limit(limit)
        cursor_values = decode_cursor(cursor, size=1)
        after_queue = "" if cursor_values is None else cursor_values[0]
        if not isinstance(after_queue, str):
            raise ValidationError("cursor 不属于队列列表")
        async with self._read_connection() as connection:
            rows = list(
                await (
                    await connection.execute(
                        "SELECT DISTINCT queue FROM messages WHERE queue > ? "
                        "ORDER BY queue LIMIT ?",
                        (after_queue, limit + 1),
                    )
                ).fetchall()
            )
            total_row = await (
                await connection.execute("SELECT COUNT(DISTINCT queue) FROM messages")
            ).fetchone()
            assert total_row is not None
            queue_names = [row["queue"] for row in rows[:limit]]
            items_list: list[QueueStats] = []
            for queue_name in queue_names:
                items_list.append(await self._queue_stats(connection, queue_name))
        next_cursor = encode_cursor(queue_names[-1]) if len(rows) > limit else None
        return Page(tuple(items_list), next_cursor, int(total_row[0]))

    async def list_message_summaries(
        self,
        queue: str,
        *,
        status: MessageStatus | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page[MessageSummary]:
        """List message metadata without reading serialized payloads."""

        self._validate_queue(queue)
        limit = validate_page_limit(limit)
        if status is not None and not isinstance(status, MessageStatus):
            raise ValidationError("status 必须是 MessageStatus")
        cursor_values = decode_cursor(cursor, size=2)
        where = ["queue=?"]
        parameters: list[Any] = [queue]
        if status is not None:
            where.append("status=?")
            parameters.append(status.value)
        if cursor_values is not None:
            created_at, message_id = cursor_values
            if (
                isinstance(created_at, bool)
                or not isinstance(created_at, (int, float))
                or not isinstance(message_id, str)
            ):
                raise ValidationError("cursor 不属于消息列表")
            where.append("(created_at < ? OR (created_at = ? AND id < ?))")
            parameters.extend((created_at, created_at, message_id))
        where_sql = " AND ".join(where)
        columns = (
            "id, queue, status, attempt, created_at, serializer_name, serializer_version, "
            "last_action, last_reason, consumer_id, delivery_id, claimed_at, lease_until, "
            "acked_at, workflow_id, parent_id, payload_pruned"
        )
        async with self._read_connection() as connection:
            rows = list(
                await (
                    await connection.execute(
                        f"SELECT {columns} FROM messages WHERE {where_sql} "
                        "ORDER BY created_at DESC, id DESC LIMIT ?",
                        (*parameters, limit + 1),
                    )
                ).fetchall()
            )
            total_row = await (
                await connection.execute(
                    f"SELECT COUNT(*) FROM messages WHERE {where_sql}", parameters
                )
            ).fetchone()
            assert total_row is not None
        items = tuple(self._message_summary(row) for row in rows[:limit])
        next_cursor = (
            encode_cursor(rows[limit - 1]["created_at"], rows[limit - 1]["id"])
            if len(rows) > limit
            else None
        )
        return Page(items, next_cursor, int(total_row[0]))

    @staticmethod
    def _message_summary(row: aiosqlite.Row) -> MessageSummary:
        return MessageSummary(
            message_id=row["id"],
            queue=row["queue"],
            status=MessageStatus(row["status"]),
            attempt=int(row["attempt"]),
            created_at=_datetime(row["created_at"]) or utc_now(),
            serializer_name=row["serializer_name"],
            serializer_version=row["serializer_version"],
            last_action=row["last_action"],
            last_reason=row["last_reason"],
            consumer_id=row["consumer_id"],
            delivery_id=row["delivery_id"],
            claimed_at=_datetime(row["claimed_at"])
            if row["claimed_at"] is not None
            else None,
            lease_until=_datetime(row["lease_until"])
            if row["lease_until"] is not None
            else None,
            acked_at=_datetime(row["acked_at"]) if row["acked_at"] is not None else None,
            workflow_id=row["workflow_id"],
            parent_id=row["parent_id"],
            payload_pruned=bool(row["payload_pruned"]),
        )

    async def list_messages(
        self,
        queue: str,
        *,
        status: MessageStatus | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page[MessageState]:
        """List queue messages newest first without changing broker state."""

        self._validate_queue(queue)
        limit = validate_page_limit(limit)
        if status is not None and not isinstance(status, MessageStatus):
            raise ValidationError("status 必须是 MessageStatus")
        cursor_values = decode_cursor(cursor, size=2)
        where = ["queue=?"]
        where.append("payload_pruned=0")
        parameters: list[Any] = [queue]
        if status is not None:
            where.append("status=?")
            parameters.append(status.value)
        if cursor_values is not None:
            created_at, message_id = cursor_values
            if (
                isinstance(created_at, bool)
                or not isinstance(created_at, (int, float))
                or not isinstance(message_id, str)
            ):
                raise ValidationError("cursor 不属于消息列表")
            where.append("(created_at < ? OR (created_at = ? AND id < ?))")
            parameters.extend((created_at, created_at, message_id))
        where_sql = " AND ".join(where)
        columns = (
            "id, envelope, serializer_name, serializer_version, status, attempt, "
            "last_action, last_reason, consumer_id, delivery_id, claimed_at, lease_until, created_at"
        )
        async with self._read_connection() as connection:
            rows = list(
                await (
                    await connection.execute(
                        f"SELECT {columns} FROM messages WHERE {where_sql} "
                        "ORDER BY created_at DESC, id DESC LIMIT ?",
                        (*parameters, limit + 1),
                    )
                ).fetchall()
            )
            total_row = await (
                await connection.execute(
                    f"SELECT COUNT(*) FROM messages WHERE {where_sql}", parameters
                )
            ).fetchone()
            assert total_row is not None
        items = tuple(self._message_state(row) for row in rows[:limit])
        next_cursor = (
            encode_cursor(rows[limit - 1]["created_at"], rows[limit - 1]["id"])
            if len(rows) > limit
            else None
        )
        return Page(items, next_cursor, int(total_row[0]))

    def _message_state(self, row: aiosqlite.Row) -> MessageState:
        return MessageState(
            message=self._decode_message(
                row["envelope"], row["serializer_name"], row["serializer_version"]
            ),
            status=MessageStatus(row["status"]),
            attempt=int(row["attempt"]),
            last_action=row["last_action"],
            last_reason=row["last_reason"],
            consumer_id=row["consumer_id"],
            delivery_id=row["delivery_id"],
            claimed_at=_datetime(row["claimed_at"])
            if row["claimed_at"] is not None
            else None,
            lease_until=_datetime(row["lease_until"])
            if row["lease_until"] is not None
            else None,
        )

    async def health_check(
        self,
        *,
        scheduler_stale_after: float | timedelta | None = None,
        scheduler_error_after: float | timedelta | None = None,
    ) -> HealthReport:
        """Run non-mutating checks for the SQLite connection and persisted data."""

        stale_after, error_after = resolve_scheduler_thresholds(
            default_stale_after=self._scheduler_stale_after,
            default_error_after=self._scheduler_error_after,
            stale_after=scheduler_stale_after,
            error_after=scheduler_error_after,
        )
        if self._closed:
            return HealthReport(
                False,
                "sqlite",
                None,
                (HealthCheck("connection", "error", "broker is closed"),),
            )
        try:
            async with self._read_connection() as connection:
                await (await connection.execute("SELECT 1")).fetchone()
                version_row = await (
                    await connection.execute(
                        "SELECT value FROM taskqx_schema WHERE key='version'"
                    )
                ).fetchone()
                index_rows = await (
                    await connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='messages'"
                    )
                ).fetchall()
                serializer_rows = await (
                    await connection.execute(
                        "SELECT DISTINCT serializer_name, serializer_version FROM messages"
                    )
                ).fetchall()
                scheduler_table = await (
                    await connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name='scheduler_heartbeats'"
                    )
                ).fetchone()
                scheduler_row = (
                    await (
                        await connection.execute(
                            "SELECT instance_id, last_tick_at, duration_seconds, processed_count "
                            "FROM scheduler_heartbeats WHERE id=1"
                        )
                    ).fetchone()
                    if scheduler_table is not None
                    else None
                )
        except Exception as exc:  # noqa: BLE001 - report driver failures as diagnostics
            return HealthReport(
                False,
                "sqlite",
                None,
                (HealthCheck("connection", "error", f"{type(exc).__name__}: {exc}"),),
            )

        checks: list[HealthCheck] = [HealthCheck("connection", "ok")]
        version = version_row["value"] if version_row is not None else None
        checks.append(
            HealthCheck(
                "schema_version",
                "ok" if version == _SQLITE_SCHEMA_VERSION else "error",
                None
                if version == _SQLITE_SCHEMA_VERSION
                else f"expected {_SQLITE_SCHEMA_VERSION}, found {version!r}",
            )
        )
        indexes = {row["name"] for row in index_rows}
        missing_indexes = sorted(_REQUIRED_SQLITE_INDEXES - indexes)
        checks.append(
            HealthCheck(
                "required_indexes",
                "ok" if not missing_indexes else "error",
                None
                if not missing_indexes
                else f"missing: {', '.join(missing_indexes)}",
            )
        )
        unavailable: list[str] = []
        for row in serializer_rows:
            name, version = row["serializer_name"], row["serializer_version"]
            try:
                self.serializer_registry.resolve(name, version)
            except SerializerUnavailableError:
                unavailable.append(f"{name}@{version}")
        checks.append(
            HealthCheck(
                "serializer_registry",
                "ok" if not unavailable else "error",
                None
                if not unavailable
                else f"unavailable: {', '.join(sorted(unavailable))}",
            )
        )
        checks.append(HealthCheck("namespace", "ok", "SQLite has no namespace"))
        checks.append(
            HealthCheck(
                "unrecoverable_errors",
                "ok" if not unavailable else "error",
                None if not unavailable else "messages require unavailable serializers",
            )
        )
        try:
            heartbeat = (
                None
                if scheduler_row is None
                else SchedulerHeartbeat(
                    instance_id=str(scheduler_row["instance_id"]),
                    last_tick_at=_datetime(float(scheduler_row["last_tick_at"]))
                    or utc_now(),
                    duration_seconds=float(scheduler_row["duration_seconds"]),
                    processed_count=int(scheduler_row["processed_count"]),
                )
            )
            checks.append(
                scheduler_health_check(
                    heartbeat,
                    now=self._now() if heartbeat is not None else None,
                    stale_after=stale_after,
                    error_after=error_after,
                )
            )
        except Exception as exc:  # noqa: BLE001 - report corrupted scheduler metadata cleanly
            checks.append(
                HealthCheck("scheduler", "error", f"{type(exc).__name__}: {exc}")
            )
        return HealthReport(
            all(check.status != "error" for check in checks),
            "sqlite",
            None,
            tuple(checks),
        )

    async def check_consistency(self, queue: str) -> ConsistencyReport:
        """Inspect persisted status/audit invariants without changing user data."""

        self._validate_queue(queue)
        await self.start()
        async with self._lock:
            assert self._connection is not None
            issues: list[ConsistencyIssue] = []
            queries = (
                (
                    "missing_dead_letter",
                    "SELECT id FROM messages m WHERE queue=? AND status='dead_lettered' AND NOT EXISTS (SELECT 1 FROM dead_letters d WHERE d.message_id=m.id)",
                ),
                (
                    "orphan_dead_letter",
                    "SELECT d.message_id FROM dead_letters d LEFT JOIN messages m ON m.id=d.message_id WHERE d.queue=? AND (m.id IS NULL OR m.status!='dead_lettered')",
                ),
                (
                    "missing_expired",
                    "SELECT id FROM messages m WHERE queue=? AND status='expired' AND NOT EXISTS (SELECT 1 FROM expired_messages e WHERE e.message_id=m.id)",
                ),
                (
                    "orphan_expired",
                    "SELECT e.message_id FROM expired_messages e LEFT JOIN messages m ON m.id=e.message_id WHERE e.queue=? AND (m.id IS NULL OR m.status!='expired')",
                ),
                (
                    "leased_without_lease",
                    "SELECT id FROM messages WHERE queue=? AND status='leased' AND (lease_until IS NULL OR delivery_id IS NULL OR lease_token IS NULL)",
                ),
                (
                    "cancelled_with_active_state",
                    (
                        "SELECT id FROM messages WHERE queue=? AND status='cancelled' AND "
                        "(available_at IS NOT NULL OR consumer_id IS NOT NULL OR delivery_id IS NOT NULL "
                        "OR lease_token IS NOT NULL OR claimed_at IS NOT NULL OR lease_until IS NOT NULL)"
                    ),
                ),
            )
            for name, query in queries:
                rows = await (
                    await self._connection.execute(query, (queue,))
                ).fetchall()
                issues.extend(ConsistencyIssue(name, row[0]) for row in rows)
            index_rows = await (
                await self._connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='messages'"
                )
            ).fetchall()
            for name in sorted(
                _REQUIRED_SQLITE_INDEXES - {row[0] for row in index_rows}
            ):
                issues.append(ConsistencyIssue("missing_index", detail=name))
        return ConsistencyReport(queue, "sqlite", None, tuple(issues))

    async def repair_consistency(
        self, queue: str, *, dry_run: bool = True
    ) -> RepairReport:
        """Propose repairs by default; apply only audit/index repairs when explicit."""

        report = await self.check_consistency(queue)
        repairable = tuple(
            issue for issue in report.issues if issue.name != "leased_without_lease"
        )
        if dry_run or not repairable:
            return RepairReport(queue, "sqlite", None, dry_run, repairable)
        await self.start()
        now = _timestamp(self._now())
        async with self._lock:
            assert self._connection is not None
            cursor = await self._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                for issue in repairable:
                    if issue.name == "missing_dead_letter":
                        row = await (
                            await cursor.execute(
                                "SELECT attempt FROM messages WHERE id=?",
                                (issue.message_id,),
                            )
                        ).fetchone()
                        if row is not None:
                            await cursor.execute(
                                "INSERT OR IGNORE INTO dead_letters VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                                (
                                    issue.message_id,
                                    queue,
                                    row[0],
                                    "consistency_repair",
                                    "repair",
                                    now,
                                    None,
                                    None,
                                ),
                            )
                    elif issue.name == "missing_expired":
                        row = await (
                            await cursor.execute(
                                "SELECT attempt FROM messages WHERE id=?",
                                (issue.message_id,),
                            )
                        ).fetchone()
                        if row is not None:
                            await cursor.execute(
                                "INSERT OR IGNORE INTO expired_messages VALUES (?, ?, ?, ?, ?)",
                                (
                                    issue.message_id,
                                    queue,
                                    row[0],
                                    MessageStatus.EXPIRED.value,
                                    now,
                                ),
                            )
                    elif issue.name == "orphan_dead_letter":
                        await cursor.execute(
                            "DELETE FROM dead_letters WHERE queue=? AND message_id=?",
                            (queue, issue.message_id),
                        )
                    elif issue.name == "orphan_expired":
                        await cursor.execute(
                            "DELETE FROM expired_messages WHERE queue=? AND message_id=?",
                            (queue, issue.message_id),
                        )
                    elif issue.name == "cancelled_with_active_state":
                        await cursor.execute(
                            "UPDATE messages SET available_at=NULL, consumer_id=NULL, delivery_id=NULL, "
                            "lease_token=NULL, claimed_at=NULL, lease_until=NULL "
                            "WHERE id=? AND status='cancelled'",
                            (issue.message_id,),
                        )
                    elif issue.name == "missing_index" and issue.detail:
                        definitions = {
                            "idx_messages_claim": "CREATE INDEX IF NOT EXISTS idx_messages_claim ON messages(queue, status, priority DESC, created_at, id)",
                            "idx_messages_lease": "CREATE INDEX IF NOT EXISTS idx_messages_lease ON messages(status, lease_until)",
                            "idx_messages_expiry": "CREATE INDEX IF NOT EXISTS idx_messages_expiry ON messages(status, expires_at)",
                        }
                        await cursor.execute(definitions[issue.detail])
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        return RepairReport(queue, "sqlite", None, False, repairable)


# Compatibility export; the implementation belongs to submission.sqlite.
SQLiteSubmissionStore = _SQLiteSubmissionStore
