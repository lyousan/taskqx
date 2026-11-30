"""高层 Worker：受控并发、异常分类、退避重试与 lease heartbeat。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import signal
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from typing_extensions import Self

from .config import normalize_duration_seconds
from .errors import (
    BrokerClosedError,
    HandlerTimeoutError,
    LeaseLostError,
    PayloadDecodingError,
    RejectMessage,
    RetryableError,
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


class TaskWorker:
    """安全封装底层 Consumer/Delivery 的应用层执行器。

    每个领取循环在完成 handler 的 ACK、Retry 或 Reject 前不会领取下一条，
    因而总 in-flight 数严格不超过 ``concurrency``。handler 被取消时不执行
    终结操作，lease 会依照后端正常回收。
    """

    def __init__(
        self,
        broker: TaskBroker,
        queue: str,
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
    ) -> None:
        if concurrency < 1:
            raise ValidationError("concurrency 必须大于等于 1")
        base = options or ConsumerOptions()
        if heartbeat_seconds is not None and heartbeat_seconds <= 0:
            raise ValidationError("heartbeat_seconds 必须为正数")
        self._handler_timeout = normalize_duration_seconds(
            handler_timeout, "handler_timeout", allow_zero=False
        )
        self._broker, self.queue, self._handler = broker, queue, handler
        self._options = ConsumerOptions(
            concurrency=1,
            lease_seconds=base.lease_seconds,
            poll_interval=base.poll_interval,
        )
        self._consumer_id = consumer_id
        # None 保持 v0.1 Worker 的消息级 max_attempts 语义；显式策略才增加
        # 更严格的 Worker 上限和退避/异常分类。
        self._retry_policy = retry_policy
        self._payload_type = payload_type
        self._heartbeat_seconds = (
            heartbeat_seconds
            if heartbeat_seconds is not None
            else base.lease_seconds / 3
        )
        self.concurrency, self._closed = concurrency, False
        self._in_flight = 0
        self._stop_event = asyncio.Event()
        self._closing_started = False
        self._closing_done = asyncio.Event()
        self._consumers: list[TaskConsumer] = []
        self._tasks: list[asyncio.Task[None]] = []
        self._around_handle: list[AroundHandleInterceptor] = (
            _validate_middleware_interceptors(around_handle, label="around_handle")
            if around_handle is not None
            else []
        )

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

    async def _emit_in_flight(self) -> None:
        await metric(
            getattr(self._broker, "metrics", None),
            "worker_in_flight",
            float(self._in_flight),
            queue=self.queue,
        )

    async def start(self) -> None:
        """启动固定数量的领取循环。重复调用是幂等的。"""
        if self._closed:
            raise ValidationError("已关闭的 Worker 不能重新启动")
        if self._tasks:
            return
        await self._emit_in_flight()
        scope_factory = getattr(self._broker, "_worker_reader_scope", None)
        scope = (
            scope_factory(self.queue, self._options)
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
                    self.queue, consumer_id=consumer_id, options=self._options
                )
                self._consumers.append(consumer)
        try:
            for consumer in self._consumers:
                await consumer.start()
        except BaseException:
            for consumer in self._consumers:
                with contextlib.suppress(Exception):
                    await consumer.close()
            self._consumers.clear()
            raise
        for index, consumer in enumerate(self._consumers):
            self._tasks.append(
                asyncio.create_task(
                    self._serve(consumer), name=f"taskqx:{self.queue}:{index}"
                )
            )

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
                    await asyncio.gather(*pending)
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

    async def _serve(self, consumer: TaskConsumer) -> None:
        consecutive_failures = 0
        while not self._closed:
            try:
                delivery = await consumer.__anext__()
            except StopAsyncIteration:
                return
            except (asyncio.CancelledError, BrokerClosedError):
                raise
            except Exception as exc:
                consecutive_failures += 1
                delay = _jittered_backoff_seconds(
                    consecutive_failures,
                    initial=_CLAIM_BACKOFF_INITIAL_SECONDS,
                    maximum=_CLAIM_BACKOFF_MAX_SECONDS,
                )
                logger.warning(
                    "taskqx consumer claim failed; backing off",
                    exc_info=(type(exc), exc, exc.__traceback__),
                    extra={
                        "backend": type(self._broker).__name__,
                        "namespace": getattr(self._broker, "_namespace", None),
                        "queue": self.queue,
                        "message_id": None,
                        "delivery_id": None,
                        "consumer_id": self._consumer_id,
                        "attempt": consecutive_failures,
                        "max_attempts": None,
                        "action": "claim",
                        "outcome": "retry",
                        "retry_delay": delay,
                        "error_type": type(exc).__name__,
                        "handler_error_type": None,
                    },
                )
                if await self._sleep_until_stopped(delay):
                    return
                continue
            consecutive_failures = 0
            await self._handle(delivery)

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

    async def _stop_heartbeat(self, heartbeat: asyncio.Task[None]) -> None:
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
        self._in_flight += 1
        heartbeat: asyncio.Task[None] | None = None
        handler_task: asyncio.Task[None] | None = None
        try:
            await self._emit_in_flight()
            heartbeat = asyncio.create_task(self._heartbeat(delivery))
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

            async def _invoke_inner() -> None:
                nonlocal handler_task
                if decode_error is not None:
                    raise decode_error
                handler_task = asyncio.create_task(self._invoke_handler(message))
                try:
                    if self._handler_timeout is None:
                        await handler_task
                        return
                    done, _ = await asyncio.wait(
                        {handler_task}, timeout=self._handler_timeout
                    )
                    if handler_task not in done:
                        await self._cancel_handler_task(handler_task)
                        await self._stop_heartbeat(heartbeat)
                        timeout_exc = HandlerTimeoutError(
                            f"handler exceeded timeout of {self._handler_timeout:g}s"
                        )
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
        except asyncio.CancelledError:
            await self._cancel_handler_task(handler_task)
            # 不在取消路径中伪造 ACK/Retry；后端会在 lease 到期后恢复消息。
            raise
        except HandlerTimeoutError as exc:
            policy = self._retry_policy or RetryPolicy()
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
            policy = self._retry_policy or RetryPolicy()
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
                    queue=self.queue,
                )
        finally:
            self._in_flight -= 1
            try:
                if heartbeat is not None:
                    await self._stop_heartbeat(heartbeat)
            finally:
                await self._emit_in_flight()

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
        policy = self._retry_policy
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

    async def _heartbeat(self, delivery: TaskDelivery) -> None:
        consecutive_failures = 0
        next_sleep = self._heartbeat_seconds
        initial_backoff = min(
            _CLAIM_BACKOFF_INITIAL_SECONDS, self._heartbeat_seconds / 2
        )
        max_backoff = min(_CLAIM_BACKOFF_MAX_SECONDS, self._heartbeat_seconds)
        while True:
            await asyncio.sleep(next_sleep)
            try:
                await delivery.extend_lease()
            except asyncio.CancelledError:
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
                next_sleep = self._heartbeat_seconds


def _reason(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _jittered_backoff_seconds(
    attempt: int, *, initial: float, maximum: float, factor: float = 2.0
) -> float:
    base = min(maximum, initial * (factor ** max(0, attempt - 1)))
    return base * (0.5 + 0.5 * random.random())
