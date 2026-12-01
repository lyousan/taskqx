"""面向扩展者的异步公共协议。"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterable, Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Protocol, overload

from .capabilities import BackendCapabilities, SubmissionCapabilities
from .consistency import ConsistencyReport, RepairReport
from .health import HealthReport
from .submission.base import PreparedSubmission
from .types import (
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
)

if TYPE_CHECKING:
    from .middleware import AroundHandleInterceptor
    from .retry import RetryPolicy
    from .worker import Handler, QueueSchedulingPolicy, QueueTarget, TaskWorker


class TaskDelivery(Protocol):
    """后端无关的 Delivery 最小契约。"""

    message: TaskMessage
    delivery_id: str
    consumer_id: str
    attempt: int
    claimed_at: datetime
    lease_until: datetime

    async def ack(self) -> FinishOutcome: ...
    async def retry(
        self,
        *,
        reason: str | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome: ...
    async def reject(
        self, *, reason: str, error: BaseException | None = None
    ) -> FinishOutcome: ...
    async def extend_lease(self, *, seconds: float | None = None) -> datetime: ...


class TaskConsumer(Protocol):
    """异步投递迭代器的协议。"""

    async def start(self) -> None: ...
    async def close(self) -> None: ...
    def __aiter__(self) -> AsyncIterator[TaskDelivery]: ...
    async def __anext__(self) -> TaskDelivery: ...


class TaskBroker(Protocol):
    """上层业务依赖的稳定 broker 协议。"""

    capabilities: BackendCapabilities

    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def submit(
        self,
        submission: SubmitRequest | None = None,
        *,
        queue: str | None = None,
        payload: Any = ...,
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
        priority: int = 0,
        rate_limit_key: str | None = None,
    ) -> SubmitResult: ...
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
    ) -> list[SubmitResult] | list[BatchSubmitItemResult]: ...
    async def submit_from(
        self, message: TaskMessage, **overrides: Any
    ) -> SubmitResult: ...
    def scheduler(
        self,
        *,
        queues: Iterable[str] | None = None,
        interval: timedelta = ...,
        instance_id: str | None = None,
    ) -> Any: ...
    def consumer(
        self,
        queue: str,
        *,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
    ) -> TaskConsumer: ...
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
    ) -> TaskWorker: ...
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
    ) -> None: ...
    async def inspect(self, queue: str) -> QueueStats: ...
    async def inspect_message(self, message_id: str) -> TaskMessage | None: ...
    async def observe_queue(self, queue: str) -> QueueStats: ...
    async def observe_message(self, message_id: str) -> TaskMessage | None: ...
    async def list_queues(
        self, *, cursor: str | None = None, limit: int = 100
    ) -> Page[QueueStats]: ...
    async def list_messages(
        self,
        queue: str,
        *,
        status: MessageStatus | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page[MessageState]: ...
    async def list_message_summaries(
        self,
        queue: str,
        *,
        status: MessageStatus | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Page[MessageSummary]: ...
    async def health_check(
        self,
        *,
        scheduler_stale_after: float | timedelta | None = None,
        scheduler_error_after: float | timedelta | None = None,
    ) -> HealthReport: ...
    async def check_consistency(self, queue: str) -> ConsistencyReport: ...
    async def repair_consistency(
        self, queue: str, *, dry_run: bool = True
    ) -> RepairReport: ...
    async def cleanup(
        self, queue: str | None = None, *, limit: int | None = None
    ) -> int: ...
    async def cancel_message(
        self, message_id: str, *, reason: str | None = None
    ) -> CancelResult: ...
    async def pause_queue(self, queue: str) -> None: ...
    async def resume_queue(self, queue: str) -> None: ...
    async def is_queue_paused(self, queue: str) -> bool: ...


class SubmissionStore(Protocol):
    """提交准入扩展点；实现必须保证其声明的原子性。"""

    capabilities: SubmissionCapabilities

    async def submit(self, submission: PreparedSubmission) -> SubmitResult:
        """在 backend 的原子边界内完成单条准入和入队。"""
        ...

    async def submit_many(
        self, submissions: list[PreparedSubmission]
    ) -> list[SubmitResult]:
        """在实现声明的批量语义下完成一组准入和入队。"""
        ...
