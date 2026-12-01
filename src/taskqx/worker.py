"""高层 Worker：受控并发、异常分类、退避重试与 lease heartbeat。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
import signal
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import timedelta
from enum import Enum
from fractions import Fraction
from typing import TYPE_CHECKING, Any, TypeAlias

from typing_extensions import Self

from .config import normalize_duration_seconds
from .errors import (
    BrokerClosedError,
    HandlerTimeoutError,
    LeaseLostError,
    PayloadDecodingError,
    RejectMessage,
    RetryableError,
    UnsupportedCapabilityError,
    ValidationError,
)
from .middleware import (
    AroundHandleInterceptor,
    HandleContext,
    run_around_handle,
)
from .middleware import (
    _validate_interceptors as _validate_middleware_interceptors,
)
from .naming import validate_persistent_name
from .observability import metric
from .payloads import decode_payload
from .retry import RetryPolicy
from .types import ConsumerOptions, FinishOutcome, TaskMessage

if TYPE_CHECKING:
    from .protocols import TaskBroker, TaskConsumer, TaskDelivery

Handler = Callable[[TaskMessage], Awaitable[None] | None]

logger = logging.getLogger(__name__)

_CLAIM_BACKOFF_INITIAL_SECONDS = 0.05
_CLAIM_BACKOFF_MAX_SECONDS = 5.0


class QueueSchedulingPolicy(str, Enum):
    """单 Worker 消费多队列时的调度策略。"""

    STRICT_PRIORITY = "strict_priority"
    WEIGHTED = "weighted"


def _validate_positive_weight(value: Any, *, label: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) <= 0
    ):
        raise ValidationError(f"{label} 必须为正有限数值")
    return float(value)


@dataclass(frozen=True, slots=True)
class QueueSpec:
    """多队列 Worker 的单队列订阅配置。"""

    queue: str
    weight: int | float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.queue, str) or not self.queue:
            raise ValidationError("QueueSpec.queue 必须为非空字符串")
        if self.weight is not None:
            _validate_positive_weight(self.weight, label="QueueSpec.weight")


QueueTarget: TypeAlias = (
    str | Sequence[str | QueueSpec] | Mapping[str, int | float]
)


def _normalize_scheduling_policy(
    policy: QueueSchedulingPolicy | str | None,
    *,
    default: QueueSchedulingPolicy,
) -> QueueSchedulingPolicy:
    if policy is None:
        return default
    if isinstance(policy, QueueSchedulingPolicy):
        return policy
    if isinstance(policy, str):
        try:
            return QueueSchedulingPolicy(policy)
        except ValueError as exc:
            raise ValidationError(
                f"不支持的 scheduling_policy {policy!r}；仅支持 'strict_priority' 或 'weighted'"
            ) from exc
    raise ValidationError(
        "scheduling_policy 必须为 QueueSchedulingPolicy、'strict_priority' 或 'weighted'"
    )


def _normalize_queue_targets(
    queue: QueueTarget,
    scheduling_policy: QueueSchedulingPolicy | str | None,
    *,
    validate_queue: Callable[[str], None],
) -> tuple[tuple[QueueSpec, ...], QueueSchedulingPolicy]:
    if isinstance(queue, str):
        validate_queue(queue)
        resolved = _normalize_scheduling_policy(
            scheduling_policy, default=QueueSchedulingPolicy.STRICT_PRIORITY
        )
        weight = 1 if resolved is QueueSchedulingPolicy.WEIGHTED else None
        return (QueueSpec(queue, weight=weight),), resolved

    if isinstance(queue, Mapping):
        if not queue:
            raise ValidationError("queue 映射不能为空")
        specs: list[QueueSpec] = []
        for raw_name, raw_weight in queue.items():
            if not isinstance(raw_name, str):
                raise ValidationError("queue 映射的键必须为队列名称字符串")
            validate_queue(raw_name)
            _validate_positive_weight(
                raw_weight, label=f"queue {raw_name!r} 的 weight"
            )
            specs.append(QueueSpec(raw_name, weight=raw_weight))
        resolved = _normalize_scheduling_policy(
            scheduling_policy, default=QueueSchedulingPolicy.WEIGHTED
        )
        if resolved is QueueSchedulingPolicy.STRICT_PRIORITY:
            raise ValidationError("strict_priority 策略不支持权重映射")
        return tuple(specs), resolved

    if isinstance(queue, (bytes, bytearray)):
        raise ValidationError("queue 必须为队列名字符串、有序队列列表或权重映射")

    if isinstance(queue, Sequence):
        if not queue:
            raise ValidationError("queue 序列不能为空")
        seen: set[str] = set()
        parsed: list[QueueSpec] = []
        has_explicit_weight = False
        for item in queue:
            if isinstance(item, str):
                validate_queue(item)
                spec = QueueSpec(item)
            elif isinstance(item, QueueSpec):
                validate_queue(item.queue)
                spec = item
                if item.weight is not None:
                    has_explicit_weight = True
            else:
                raise ValidationError(
                    "queue 序列元素必须为队列名称字符串或 QueueSpec"
                )
            if spec.queue in seen:
                raise ValidationError(f"queue 列表中不能包含重复队列 {spec.queue!r}")
            seen.add(spec.queue)
            parsed.append(spec)
        default_policy = (
            QueueSchedulingPolicy.WEIGHTED
            if has_explicit_weight
            else QueueSchedulingPolicy.STRICT_PRIORITY
        )
        resolved = _normalize_scheduling_policy(
            scheduling_policy, default=default_policy
        )
        if resolved is QueueSchedulingPolicy.STRICT_PRIORITY and has_explicit_weight:
            raise ValidationError("strict_priority 策略不支持 QueueSpec.weight 配置")
        if resolved is QueueSchedulingPolicy.WEIGHTED:
            parsed = [
                QueueSpec(
                    spec.queue,
                    weight=1 if spec.weight is None else spec.weight,
                )
                for spec in parsed
            ]
        return tuple(parsed), resolved

    raise ValidationError("queue 必须为队列名字符串、有序队列列表或权重映射")


class _MultiQueueScheduler:
    """Coordinate multi-queue candidate ordering across worker slots."""

    def __init__(
        self,
        specs: tuple[QueueSpec, ...],
        policy: QueueSchedulingPolicy,
    ) -> None:
        self._queues = tuple(spec.queue for spec in specs)
        self._order_index = {spec.queue: idx for idx, spec in enumerate(specs)}
        self._policy = policy
        self._strides: dict[str, Fraction] = {}
        self._passes: dict[str, Fraction] = {}
        if policy is QueueSchedulingPolicy.WEIGHTED:
            for spec in specs:
                weight_fraction = Fraction(
                    str(1 if spec.weight is None else spec.weight)
                )
                self._strides[spec.queue] = Fraction(1) / weight_fraction
                self._passes[spec.queue] = Fraction(0)

    def candidate_order(self, eligible: Sequence[str]) -> tuple[str, ...]:
        eligible_set = set(eligible)
        if self._policy is QueueSchedulingPolicy.STRICT_PRIORITY:
            return tuple(q for q in self._queues if q in eligible_set)
        return tuple(
            sorted(
                (q for q in self._queues if q in eligible_set),
                key=lambda q: (self._passes[q], self._order_index[q]),
            )
        )

    def record_outcome(
        self, chosen: str, missed: Sequence[str], eligible: Sequence[str]
    ) -> None:
        if self._policy is not QueueSchedulingPolicy.WEIGHTED:
            return
        missed_set = set(missed)
        min_active_before = min(
            (self._passes[q] for q in eligible if q not in missed_set),
            default=self._passes[chosen],
        )
        self._passes[chosen] += self._strides[chosen]
        for queue_name in missed:
            self._passes[queue_name] = max(
                self._passes[queue_name] + self._strides[queue_name],
                min_active_before,
            )
        floor = min(self._passes.values())
        if floor > 0:
            for queue_name in self._passes:
                self._passes[queue_name] -= floor

    def on_recovered(self, queue: str, eligible: Sequence[str]) -> None:
        if self._policy is not QueueSchedulingPolicy.WEIGHTED:
            return
        active_passes = [self._passes[q] for q in eligible if q != queue]
        if active_passes:
            self._passes[queue] = max(self._passes[queue], min(active_passes))


class TaskWorker:
    """安全封装底层 Consumer/Delivery 的应用层执行器。

    每个领取循环在完成 handler 的 ACK、Retry 或 Reject 前不会领取下一条，
    因而总 in-flight 数严格不超过 ``concurrency``。handler 被取消时不执行
    终结操作，lease 会依照后端正常回收。
    """

    def __init__(
        self,
        broker: TaskBroker,
        queue: QueueTarget,
        handler: Handler,
        *,
        concurrency: int,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
        retry_policy: RetryPolicy | None = None,
        heartbeat_seconds: float | None = None,
        payload_type: type[Any] | None = None,
        handler_timeout: float | timedelta | None = None,
        around_handle: Iterable[AroundHandleInterceptor] | None = None,
        scheduling_policy: QueueSchedulingPolicy | str | None = None,
    ) -> None:
        if (
            isinstance(concurrency, bool)
            or not isinstance(concurrency, int)
            or concurrency < 1
        ):
            raise ValidationError("concurrency 必须大于等于 1")
        if options is not None and (
            options.lease_seconds <= 0
            or options.poll_interval < 0
            or options.concurrency < 1
        ):
            raise ValidationError("消费者参数必须有效")
        if heartbeat_seconds is not None and (
            isinstance(heartbeat_seconds, bool)
            or not isinstance(heartbeat_seconds, (int, float))
            or not math.isfinite(float(heartbeat_seconds))
            or float(heartbeat_seconds) <= 0
        ):
            raise ValidationError("heartbeat_seconds 必须为正数")

        queue_validator = getattr(broker, "_validate_queue", None)

        def _validate_name(name: str) -> None:
            if callable(queue_validator):
                queue_validator(name)
            else:
                validate_persistent_name(name, label="queue")

        specs, resolved_policy = _normalize_queue_targets(
            queue, scheduling_policy, validate_queue=_validate_name
        )

        self._handler_timeout = normalize_duration_seconds(
            handler_timeout, "handler_timeout", allow_zero=False
        )
        self._broker = broker
        self._queue_specs = specs
        self._queues = tuple(spec.queue for spec in specs)
        self._scheduling_policy = resolved_policy
        self.queue = self._queues[0] if len(self._queues) == 1 else ",".join(self._queues)
        self._handler = handler

        configured_queues = getattr(broker, "_queues", None)
        queue_config_fn = getattr(broker, "_queue_config", None)
        self._queue_options: dict[str, ConsumerOptions] = {}
        self._queue_retry_policies: dict[str, RetryPolicy | None] = {}
        self._queue_handler_timeouts: dict[str, float | None] = {}
        self._queue_heartbeats: dict[str, float] = {}

        for queue_name in self._queues:
            q_cfg = (
                queue_config_fn(queue_name)
                if callable(queue_config_fn)
                and isinstance(configured_queues, Mapping)
                and queue_name in configured_queues
                else None
            )
            if options is not None:
                q_opts = ConsumerOptions(
                    concurrency=1,
                    lease_seconds=options.lease_seconds,
                    poll_interval=options.poll_interval,
                )
            else:
                default_opts = ConsumerOptions()
                lease_s = (
                    q_cfg.lease.total_seconds()
                    if q_cfg is not None
                    else default_opts.lease_seconds
                )
                q_opts = ConsumerOptions(
                    concurrency=1,
                    lease_seconds=lease_s,
                    poll_interval=default_opts.poll_interval,
                )
            self._queue_options[queue_name] = q_opts
            self._queue_retry_policies[queue_name] = (
                retry_policy
                if retry_policy is not None
                else (q_cfg.retry_policy if q_cfg is not None else None)
            )
            self._queue_handler_timeouts[queue_name] = (
                self._handler_timeout
                if self._handler_timeout is not None
                else normalize_duration_seconds(
                    q_cfg.handler_timeout if q_cfg is not None else None,
                    "QueueConfig.handler_timeout",
                    allow_zero=False,
                )
            )
            self._queue_heartbeats[queue_name] = (
                float(heartbeat_seconds)
                if heartbeat_seconds is not None
                else q_opts.lease_seconds / 3
            )

        primary_queue = self._queues[0]
        self._options = self._queue_options[primary_queue]
        self._consumer_id = consumer_id
        # None 保持 v0.1 Worker 的消息级 max_attempts 语义；显式策略才增加
        # 更严格的 Worker 上限和退避/异常分类。
        self._retry_policy = self._queue_retry_policies[primary_queue]
        self._explicit_retry_policy = retry_policy
        self._payload_type = payload_type
        self._heartbeat_seconds = self._queue_heartbeats[primary_queue]
        self.concurrency, self._closed = concurrency, False
        self._in_flight = 0
        self._in_flight_by_queue: dict[str, int] = {q: 0 for q in self._queues}
        self._stop_event = asyncio.Event()
        self._closing_started = False
        self._closing_done = asyncio.Event()
        self._consumers: list[TaskConsumer] = []
        self._queue_consumers: dict[str, TaskConsumer] = {}
        self._queue_readers: dict[str, Any] = {}
        self._claim_lock = asyncio.Lock()
        self._claim_failures: dict[str, int] = {q: 0 for q in self._queues}
        self._backoff_until: dict[str, float] = {}
        self._scheduler = _MultiQueueScheduler(
            self._queue_specs, self._scheduling_policy
        )
        self._tasks: list[asyncio.Task[None]] = []
        self._around_handle: list[AroundHandleInterceptor] = (
            _validate_middleware_interceptors(around_handle, label="around_handle")
            if around_handle is not None
            else []
        )

    @property
    def queues(self) -> tuple[str, ...]:
        """返回当前 Worker 监听的有序队列名称元组。"""

        return self._queues

    @property
    def queue_specs(self) -> tuple[QueueSpec, ...]:
        """返回标准化后的队列订阅规格。"""

        return self._queue_specs

    @property
    def scheduling_policy(self) -> QueueSchedulingPolicy:
        """返回生效的多队列调度策略。"""

        return self._scheduling_policy

    @property
    def around_handle_interceptors(self) -> tuple[AroundHandleInterceptor, ...]:
        """返回在 Worker 侧注册的 around_handle 拦截器只读快照。"""

        return tuple(self._around_handle)

    def add_around_handle(self, interceptor: AroundHandleInterceptor) -> None:
        """在启动前注册一个包裹 handler 执行的 around_handle 拦截器。"""

        if self._tasks or self._closed:
            raise ValidationError("Worker 启动或关闭后不能注册 around_handle 拦截器")
        if not callable(interceptor):
            raise ValidationError("around_handle interceptor 必须可调用")
        self._around_handle.append(interceptor)

    def _effective_around_handle(self) -> tuple[AroundHandleInterceptor, ...]:
        middleware = getattr(self._broker, "middleware", None)
        broker_interceptors = getattr(middleware, "around_handle_interceptors", ())
        return (*broker_interceptors, *self._around_handle)

    async def _emit_in_flight(self, queue: str | None = None) -> None:
        metrics = getattr(self._broker, "metrics", None)
        if queue is None:
            for item_queue in self._queues:
                await metric(
                    metrics,
                    "worker_in_flight",
                    float(self._in_flight_by_queue.get(item_queue, 0)),
                    queue=item_queue,
                )
            return
        await metric(
            metrics,
            "worker_in_flight",
            float(self._in_flight_by_queue.get(queue, 0)),
            queue=queue,
        )

    async def start(self) -> None:
        """启动固定数量的领取循环。重复调用是幂等的。"""
        if self._closed:
            raise ValidationError("已关闭的 Worker 不能重新启动")
        if self._tasks:
            return
        await self._emit_in_flight()
        scope_factory = getattr(self._broker, "_worker_reader_scope", None)
        if len(self._queues) == 1:
            single_queue = self._queues[0]
            scope = (
                scope_factory(single_queue, self._options)
                if callable(scope_factory)
                else contextlib.nullcontext()
            )
            with scope:
                for index in range(self.concurrency):
                    consumer_id = (
                        None
                        if self._consumer_id is None
                        else f"{self._consumer_id}-{index + 1}"
                    )
                    consumer = self._broker.consumer(
                        single_queue, consumer_id=consumer_id, options=self._options
                    )
                    self._consumers.append(consumer)
            await self._start_consumers()
            for index, consumer in enumerate(self._consumers):
                self._tasks.append(
                    asyncio.create_task(
                        self._serve(consumer), name=f"taskqx:{self.queue}:{index}"
                    )
                )
            return

        scope = (
            scope_factory(self._queue_options)
            if callable(scope_factory)
            else contextlib.nullcontext()
        )
        with scope as readers:
            if isinstance(readers, Mapping):
                self._queue_readers = dict(readers)
            try:
                for queue_name in self._queues:
                    consumer_id = (
                        None
                        if self._consumer_id is None
                        else f"{self._consumer_id}-{queue_name}"
                    )
                    consumer = self._broker.consumer(
                        queue_name,
                        consumer_id=consumer_id,
                        options=self._queue_options[queue_name],
                    )
                    self._consumers.append(consumer)
                    self._queue_consumers[queue_name] = consumer
                    if queue_name not in self._queue_readers:
                        coord = getattr(consumer, "_coordinator", None)
                        if coord is not None and callable(
                            getattr(coord, "wait_ready", None)
                        ):
                            self._queue_readers[queue_name] = coord
            except BaseException:
                await self._close_consumers_safely()
                raise
        await self._start_consumers()
        for index in range(self.concurrency):
            self._tasks.append(
                asyncio.create_task(
                    self._serve_multi(), name=f"taskqx:{self.queue}:{index}"
                )
            )

    async def _close_consumers_safely(self) -> None:
        for consumer in self._consumers:
            with contextlib.suppress(Exception):
                await consumer.close()
        self._consumers.clear()
        self._queue_consumers.clear()
        self._queue_readers.clear()

    async def _start_consumers(self) -> None:
        try:
            for consumer in self._consumers:
                await consumer.start()
        except BaseException:
            await self._close_consumers_safely()
            raise

    async def run(
        self,
        *,
        shutdown_timeout: float | timedelta | None = None,
        handle_signals: bool = False,
    ) -> None:
        """运行直到调用方取消、收到停机信号或调用 :meth:`close`。"""
        timeout_seconds = normalize_duration_seconds(
            shutdown_timeout, "shutdown_timeout", allow_zero=True
        )
        if not isinstance(handle_signals, bool):
            raise ValidationError("handle_signals 必须为 bool")
        await self.start()
        loop = asyncio.get_running_loop()
        registered_signals: list[tuple[signal.Signals, Any]] = []
        signal_shutdown_task: asyncio.Task[None] | None = None

        def _on_signal() -> None:
            nonlocal signal_shutdown_task
            if signal_shutdown_task is None:
                signal_shutdown_task = loop.create_task(
                    self.close(timeout=timeout_seconds),
                    name=f"taskqx:{self.queue}:shutdown",
                )

        if handle_signals:
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    previous_handler = signal.getsignal(sig)
                    loop.add_signal_handler(sig, _on_signal)
                    registered_signals.append((sig, previous_handler))
                except (NotImplementedError, RuntimeError) as exc:
                    logger.warning(
                        "taskqx failed to install signal handler",
                        extra={
                            "backend": type(self._broker).__name__,
                            "namespace": getattr(self._broker, "_namespace", None),
                            "queue": self.queue,
                            "signal": sig.name,
                            "error_type": type(exc).__name__,
                        },
                    )
        try:
            await self._await_run_tasks()
        except asyncio.CancelledError:
            await self._cancel_all_tasks()
            raise
        finally:
            for sig, previous_handler in registered_signals:
                with contextlib.suppress(NotImplementedError, RuntimeError):
                    loop.remove_signal_handler(sig)
                if (
                    previous_handler is not None
                    and getattr(previous_handler, "__module__", "")
                    != "asyncio.unix_events"
                ):
                    with contextlib.suppress(ValueError, OSError):
                        signal.signal(sig, previous_handler)
            if signal_shutdown_task is not None:
                await asyncio.gather(signal_shutdown_task, return_exceptions=True)

    async def _await_run_tasks(self) -> None:
        pending: set[asyncio.Task[None]] = set(self._tasks)
        while pending:
            done, pending = await asyncio.wait(
                pending, return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                if task.cancelled():
                    continue
                exc = task.exception()
                if exc is not None and not self._closing_started:
                    await self._cancel_all_tasks()
                    raise exc
        if self._closing_started:
            await self._closing_done.wait()

    async def _cancel_all_tasks(self) -> None:
        self._closed = True
        self._stop_event.set()
        for consumer in self._consumers:
            await consumer.close()
        current = asyncio.current_task()
        pending = [task for task in self._tasks if task is not current]
        for task in pending:
            if not task.done():
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self, timeout: float | timedelta | None = None) -> None:
        """停止新领取并等待正在执行的 handler 正常终结；超时后取消剩余任务且不伪造 ACK。"""
        timeout_seconds = normalize_duration_seconds(
            timeout, "timeout", allow_zero=True
        )
        if self._closing_started:
            await self._closing_done.wait()
            return
        self._closing_started = True
        self._closed = True
        self._stop_event.set()
        try:
            for consumer in self._consumers:
                await consumer.close()
            current = asyncio.current_task()
            pending = [task for task in self._tasks if task is not current]
            if pending:
                if timeout_seconds is None:
                    results = await asyncio.gather(*pending, return_exceptions=True)
                    for result in results:
                        if isinstance(result, BaseException) and not isinstance(
                            result, asyncio.CancelledError
                        ):
                            raise result
                else:
                    done, not_done = await asyncio.wait(
                        pending, timeout=timeout_seconds
                    )
                    if not_done:
                        logger.warning(
                            "taskqx worker shutdown timed out; cancelling remaining tasks",
                            extra={
                                "backend": type(self._broker).__name__,
                                "namespace": getattr(self._broker, "_namespace", None),
                                "queue": self.queue,
                                "message_id": None,
                                "delivery_id": None,
                                "consumer_id": self._consumer_id,
                                "attempt": None,
                                "max_attempts": None,
                                "action": "shutdown",
                                "outcome": "timed_out",
                                "retry_delay": None,
                                "error_type": "TimeoutError",
                                "handler_error_type": None,
                                "remaining_tasks": len(not_done),
                                "shutdown_timeout": timeout_seconds,
                            },
                        )
                        for task in not_done:
                            task.cancel()
                        await asyncio.gather(*not_done, return_exceptions=True)
                    for task in done:
                        if not task.cancelled():
                            exc = task.exception()
                            if exc is not None:
                                raise exc
        except asyncio.CancelledError:
            current = asyncio.current_task()
            for task in self._tasks:
                if task is not current and not task.done():
                    task.cancel()
            pending = [task for task in self._tasks if task is not current]
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            raise
        finally:
            self._closing_done.set()

    def _log_claim_failure(
        self, queue: str, attempt: int, delay: float, error: BaseException
    ) -> None:
        logger.warning(
            "taskqx consumer claim failed; backing off",
            exc_info=(type(error), error, error.__traceback__),
            extra={
                "backend": type(self._broker).__name__,
                "namespace": getattr(self._broker, "_namespace", None),
                "queue": queue,
                "message_id": None,
                "delivery_id": None,
                "consumer_id": self._consumer_id,
                "attempt": attempt,
                "max_attempts": None,
                "action": "claim",
                "outcome": "retry",
                "retry_delay": delay,
                "error_type": type(error).__name__,
                "handler_error_type": None,
            },
        )

    async def _serve(self, consumer: TaskConsumer) -> None:
        consecutive_failures = 0
        while not self._closed:
            try:
                delivery = await consumer.__anext__()
            except StopAsyncIteration:
                return
            except (asyncio.CancelledError, BrokerClosedError):
                raise
            except Exception as exc:  # noqa: BLE001 - transient claim errors must trigger backoff.
                consecutive_failures += 1
                delay = _jittered_backoff_seconds(
                    consecutive_failures,
                    initial=_CLAIM_BACKOFF_INITIAL_SECONDS,
                    maximum=_CLAIM_BACKOFF_MAX_SECONDS,
                )
                self._log_claim_failure(self.queue, consecutive_failures, delay, exc)
                if await self._sleep_until_stopped(delay):
                    return
                continue
            consecutive_failures = 0
            await self._handle(delivery)

    async def _serve_multi(self) -> None:
        while not self._closed:
            delivery = await self._claim_next()
            if delivery is None:
                return
            await self._handle(delivery)

    async def _try_claim_consumer(
        self, queue_name: str, consumer: TaskConsumer
    ) -> TaskDelivery | None:
        claim_once = getattr(consumer, "_claim_once", None)
        if callable(claim_once):
            return await claim_once()
        broker_claim = getattr(self._broker, "_claim", None)
        if callable(broker_claim):
            consumer_id = getattr(consumer, "consumer_id", None) or self._consumer_id or queue_name
            opts = self._queue_options[queue_name]
            return await broker_claim(queue_name, consumer_id, opts.lease_seconds)
        raise UnsupportedCapabilityError(
            "多队列 Worker 需要支持单次非阻塞领取的 Consumer 或 Broker"
        )

    def _record_queue_claim_failure(self, queue_name: str, error: BaseException) -> float:
        attempt = self._claim_failures.get(queue_name, 0) + 1
        self._claim_failures[queue_name] = attempt
        delay = _jittered_backoff_seconds(
            attempt,
            initial=_CLAIM_BACKOFF_INITIAL_SECONDS,
            maximum=_CLAIM_BACKOFF_MAX_SECONDS,
        )
        self._backoff_until[queue_name] = time.monotonic() + delay
        self._log_claim_failure(queue_name, attempt, delay, error)
        return delay

    async def _claim_next(self) -> TaskDelivery | None:
        async with self._claim_lock:
            while not self._closed:
                now = time.monotonic()
                eligible: list[str] = []
                recovered: list[str] = []
                for q in self._queues:
                    retry_at = self._backoff_until.get(q)
                    if retry_at is None or now >= retry_at:
                        if retry_at is not None:
                            self._backoff_until.pop(q, None)
                            recovered.append(q)
                        eligible.append(q)
                for q in recovered:
                    self._scheduler.on_recovered(q, eligible)

                unclaimable_ready_queues: set[str] = set()
                if eligible:
                    order = self._scheduler.candidate_order(eligible)
                    missed: list[str] = []
                    for queue_name in order:
                        if self._closed:
                            return None
                        consumer = self._queue_consumers[queue_name]
                        try:
                            delivery = await self._try_claim_consumer(queue_name, consumer)
                        except StopAsyncIteration:
                            return None
                        except (asyncio.CancelledError, BrokerClosedError):
                            raise
                        except Exception as exc:  # noqa: BLE001 - transient claim errors must back off per queue.
                            self._record_queue_claim_failure(queue_name, exc)
                            missed.append(queue_name)
                            continue
                        self._claim_failures[queue_name] = 0
                        if delivery is not None:
                            self._scheduler.record_outcome(queue_name, missed, order)
                            return delivery
                        missed.append(queue_name)
                        reader = self._queue_readers.get(queue_name)
                        if reader is not None and reader.has_ready_entries():
                            unclaimable_ready_queues.add(queue_name)

                if self._closed:
                    return None
                await self._wait_for_work(frozenset(unclaimable_ready_queues))
            return None

    async def _wait_for_work(
        self, unclaimable_ready_queues: frozenset[str] = frozenset()
    ) -> None:
        now = time.monotonic()
        eligible = [
            q
            for q in self._queues
            if q not in self._backoff_until or now >= self._backoff_until[q]
        ]
        timeout: float | None = None
        if self._backoff_until:
            timeout = max(0.0, min(self._backoff_until.values()) - now)

        if not eligible:
            if timeout is not None and timeout > 0:
                await self._sleep_until_stopped(timeout)
            return

        eligible_readers = [
            (q, self._queue_readers[q]) for q in eligible if q in self._queue_readers
        ]
        if len(eligible_readers) == len(eligible):
            if any(
                reader.has_ready_entries()
                for q, reader in eligible_readers
                if q not in unclaimable_ready_queues
            ):
                return
            waitable_readers = [
                (q, reader)
                for q, reader in eligible_readers
                if q not in unclaimable_ready_queues
            ]
            wait_timeout = timeout
            if unclaimable_ready_queues:
                throttle_wait = max(self._options.poll_interval, 0.02)
                wait_timeout = (
                    throttle_wait
                    if wait_timeout is None
                    else min(wait_timeout, throttle_wait)
                )
            if not waitable_readers:
                if wait_timeout is not None and wait_timeout > 0:
                    await self._sleep_until_stopped(wait_timeout)
                elif not self._closed:
                    await asyncio.sleep(0)
                return
            stop_task = asyncio.create_task(self._stop_event.wait())
            wait_tasks = {
                q: asyncio.create_task(reader.wait_ready())
                for q, reader in waitable_readers
            }
            all_tasks: set[asyncio.Task[Any]] = {stop_task, *wait_tasks.values()}
            done, pending = await asyncio.wait(
                all_tasks, timeout=wait_timeout, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                if not task.done():
                    task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if stop_task in done or self._closed:
                return
            for q, task in wait_tasks.items():
                if task in done and not task.cancelled():
                    exc = task.exception()
                    if exc is not None:
                        if isinstance(exc, (asyncio.CancelledError, BrokerClosedError)):
                            raise exc
                        self._record_queue_claim_failure(q, exc)
            return

        wait_s = self._options.poll_interval
        if timeout is not None:
            wait_s = min(wait_s, timeout)
        if wait_s > 0:
            await self._sleep_until_stopped(wait_s)
        elif not self._closed:
            await asyncio.sleep(0)

    async def _sleep_until_stopped(self, seconds: float) -> bool:
        if self._closed:
            return True
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return self._closed

    async def _invoke_handler(self, message: TaskMessage) -> None:
        result = self._handler(message)
        if result is not None:
            await result

    async def _stop_heartbeat(
        self, heartbeat: asyncio.Task[None], stop_event: asyncio.Event
    ) -> None:
        stop_event.set()
        if not heartbeat.done():
            heartbeat.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat

    async def _cancel_handler_task(self, task: asyncio.Task[None] | None) -> None:
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    async def _handle(self, delivery: TaskDelivery) -> None:
        queue = delivery.message.queue
        handler_timeout = self._queue_handler_timeouts.get(queue, self._handler_timeout)
        retry_policy = self._queue_retry_policies.get(queue, self._retry_policy)
        self._in_flight += 1
        self._in_flight_by_queue[queue] = self._in_flight_by_queue.get(queue, 0) + 1
        heartbeat: asyncio.Task[None] | None = None
        hb_stop = asyncio.Event()
        handler_task: asyncio.Task[None] | None = None
        try:
            await self._emit_in_flight(queue)
            heartbeat = asyncio.create_task(self._heartbeat(delivery, hb_stop))
            started_at = time.perf_counter()
            interceptors = self._effective_around_handle()
            message = delivery.message
            decode_error: PayloadDecodingError | None = None
            if self._payload_type is not None:
                try:
                    message = replace(
                        message,
                        payload=decode_payload(
                            message.payload,
                            self._payload_type,
                            schema_name=message.payload_schema_name,
                            schema_version=message.payload_schema_version,
                        ),
                    )
                except PayloadDecodingError as exc:
                    decode_error = exc

            timed_out_exc: HandlerTimeoutError | None = None

            async def _invoke_inner() -> None:
                nonlocal handler_task, timed_out_exc
                if decode_error is not None:
                    raise decode_error
                handler_task = asyncio.create_task(self._invoke_handler(message))
                try:
                    if handler_timeout is None:
                        await handler_task
                        return
                    done, _ = await asyncio.wait(
                        {handler_task}, timeout=handler_timeout
                    )
                    if handler_task not in done:
                        await self._cancel_handler_task(handler_task)
                        await self._stop_heartbeat(heartbeat, hb_stop)
                        timeout_exc = HandlerTimeoutError(
                            f"handler exceeded timeout of {handler_timeout:g}s"
                        )
                        timed_out_exc = timeout_exc
                        self._log_failure(
                            logging.WARNING,
                            "taskqx handler timed out",
                            delivery,
                            timeout_exc,
                            action="timeout",
                            outcome="timed_out",
                        )
                        raise timeout_exc
                    await handler_task
                except asyncio.CancelledError:
                    await self._cancel_handler_task(handler_task)
                    raise

            if not interceptors:
                await _invoke_inner()
            else:
                context = HandleContext(
                    message=message,
                    delivery_id=delivery.delivery_id,
                    consumer_id=delivery.consumer_id,
                    attempt=delivery.attempt,
                    claimed_at=delivery.claimed_at,
                    lease_until=delivery.lease_until,
                )
                await run_around_handle(interceptors, context, _invoke_inner)
                if timed_out_exc is not None:
                    raise timed_out_exc
        except asyncio.CancelledError:
            await self._cancel_handler_task(handler_task)
            # 不在取消路径中伪造 ACK/Retry；后端会在 lease 到期后恢复消息。
            raise
        except HandlerTimeoutError as exc:
            policy = retry_policy or RetryPolicy()
            if isinstance(exc, policy.reject_on):
                await self._reject(delivery, exc, _reason(exc))
            else:
                await self._retry(delivery, exc)
        except RejectMessage as exc:
            await self._reject(delivery, exc, _reason(exc))
        except PayloadDecodingError as exc:
            await self._reject(delivery, exc, "poison_payload")
        except RetryableError as exc:
            await self._retry(delivery, exc)
        except Exception as exc:  # noqa: BLE001 - handler exceptions require a terminal result.
            policy = retry_policy or RetryPolicy()
            if policy.should_retry(exc):
                await self._retry(delivery, exc)
            else:
                await self._reject(delivery, exc, _reason(exc))
        else:
            if await self._ack(delivery):
                await metric(
                    getattr(self._broker, "metrics", None),
                    "processing_duration",
                    time.perf_counter() - started_at,
                    queue=queue,
                )
        finally:
            self._in_flight -= 1
            self._in_flight_by_queue[queue] = max(
                0, self._in_flight_by_queue.get(queue, 0) - 1
            )
            try:
                if heartbeat is not None:
                    await self._stop_heartbeat(heartbeat, hb_stop)
            finally:
                await self._emit_in_flight(queue)

    async def _run_terminal(
        self,
        delivery: TaskDelivery,
        action: str,
        call: Callable[[], Awaitable[FinishOutcome]],
        *,
        handler_error_type: str | None = None,
    ) -> FinishOutcome | None:
        try:
            return await call()
        except (asyncio.CancelledError, BrokerClosedError):
            raise
        except LeaseLostError as exc:
            await self._record_lease_lost(
                delivery,
                exc,
                action=action,
                handler_error_type=handler_error_type,
            )
            return None
        except Exception as transition_error:  # noqa: BLE001 - terminal faults must be logged without faking ACK.
            self._log_failure(
                logging.ERROR,
                f"taskqx {action} state transition failed",
                delivery,
                transition_error,
                action=action,
                outcome="failed",
                handler_error_type=handler_error_type,
            )
            return None

    async def _ack(self, delivery: TaskDelivery) -> bool:
        return await self._run_terminal(delivery, "ack", delivery.ack) is not None

    async def _retry(self, delivery: TaskDelivery, error: BaseException) -> None:
        policy = self._queue_retry_policies.get(
            delivery.message.queue, self._retry_policy
        )
        delay = None if policy is None else policy.delay_for(delivery.attempt)
        self._log_failure(
            logging.WARNING,
            "taskqx handler failed; retrying message",
            delivery,
            error,
            action="retry",
            retry_delay=delay,
        )
        outcome = await self._run_terminal(
            delivery,
            "retry",
            lambda: (
                delivery.retry(reason=_reason(error))
                if policy is None
                else delivery.retry(
                    reason=_reason(error), delay=delay, max_attempts=policy.max_attempts
                )
            ),
            handler_error_type=type(error).__name__,
        )
        if outcome is FinishOutcome.DEAD_LETTERED:
            self._log_failure(
                logging.ERROR,
                "taskqx retry limit exhausted; message dead-lettered",
                delivery,
                error,
                action="retry",
                outcome=outcome.value,
                retry_delay=delay,
            )

    async def _reject(
        self, delivery: TaskDelivery, error: BaseException, reason: str
    ) -> None:
        outcome = await self._run_terminal(
            delivery,
            "reject",
            lambda: delivery.reject(reason=reason, error=error),
            handler_error_type=type(error).__name__,
        )
        if outcome is None:
            return
        self._log_failure(
            logging.ERROR,
            "taskqx message dead-lettered",
            delivery,
            error,
            action="reject",
            outcome=outcome.value,
        )

    async def _record_lease_lost(
        self,
        delivery: TaskDelivery,
        error: LeaseLostError,
        *,
        action: str,
        handler_error_type: str | None = None,
    ) -> None:
        self._log_failure(
            logging.WARNING,
            f"taskqx delivery lease lost during {action}",
            delivery,
            error,
            action=action,
            outcome="lease_lost",
            handler_error_type=handler_error_type,
        )
        if not getattr(error, "metric_recorded", False):
            await metric(
                getattr(self._broker, "metrics", None),
                "lease_lost_total",
                queue=delivery.message.queue,
            )

    def _log_failure(
        self,
        level: int,
        message: str,
        delivery: TaskDelivery,
        error: BaseException,
        *,
        action: str,
        outcome: str | None = None,
        retry_delay: timedelta | None = None,
        handler_error_type: str | None = None,
    ) -> None:
        """Log a payload-free, correlatable failure with its original traceback."""

        task = delivery.message
        logger.log(
            level,
            message,
            exc_info=(type(error), error, error.__traceback__),
            extra={
                "backend": type(self._broker).__name__,
                "namespace": getattr(self._broker, "_namespace", None),
                "queue": task.queue,
                "message_id": task.id,
                "delivery_id": delivery.delivery_id,
                "consumer_id": delivery.consumer_id,
                "attempt": delivery.attempt,
                "max_attempts": task.max_attempts,
                "action": action,
                "outcome": outcome,
                "retry_delay": None
                if retry_delay is None
                else retry_delay.total_seconds(),
                "error_type": type(error).__name__,
                "handler_error_type": handler_error_type,
            },
        )

    async def _heartbeat(
        self, delivery: TaskDelivery, stop_event: asyncio.Event | None = None
    ) -> None:
        heartbeat_seconds = self._queue_heartbeats.get(
            delivery.message.queue, self._heartbeat_seconds
        )
        consecutive_failures = 0
        next_sleep = heartbeat_seconds
        initial_backoff = min(_CLAIM_BACKOFF_INITIAL_SECONDS, heartbeat_seconds / 2)
        max_backoff = min(_CLAIM_BACKOFF_MAX_SECONDS, heartbeat_seconds)
        while stop_event is None or not stop_event.is_set():
            if stop_event is not None:
                wait_task = asyncio.create_task(stop_event.wait())
                try:
                    await asyncio.wait({wait_task}, timeout=next_sleep)
                finally:
                    if not wait_task.done():
                        wait_task.cancel()
                if stop_event.is_set():
                    return
            else:
                await asyncio.sleep(next_sleep)

            extend_task = asyncio.create_task(delivery.extend_lease())
            try:
                await asyncio.wait({extend_task})
                extend_task.result()
            except asyncio.CancelledError:
                if not extend_task.done():
                    extend_task.cancel()
                    with contextlib.suppress(BaseException):
                        await extend_task
                elif not extend_task.cancelled():
                    _ = extend_task.exception()
                raise
            except (LeaseLostError, BrokerClosedError):
                # Handler 结束后 ACK/Retry 会再次得到明确的 LeaseLostError；
                # heartbeat 自身不应在 finally 阶段覆盖业务终结结果。
                return
            except Exception as exc:  # noqa: BLE001 - transient heartbeat errors must be logged and retried.
                consecutive_failures += 1
                next_sleep = _jittered_backoff_seconds(
                    consecutive_failures,
                    initial=initial_backoff,
                    maximum=max_backoff,
                )
                self._log_failure(
                    logging.WARNING,
                    "taskqx lease heartbeat failed; retrying",
                    delivery,
                    exc,
                    action="extend_lease",
                    outcome="retry",
                    retry_delay=timedelta(seconds=next_sleep),
                )
            else:
                consecutive_failures = 0
                next_sleep = heartbeat_seconds


def _reason(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _jittered_backoff_seconds(
    attempt: int, *, initial: float, maximum: float, factor: float = 2.0
) -> float:
    base = min(maximum, initial * (factor ** max(0, attempt - 1)))
    return base * (0.5 + 0.5 * random.random())
