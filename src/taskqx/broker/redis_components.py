"""Redis backend 的 Delivery 与 Consumer 运行时组件。"""

from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections import deque
from collections.abc import AsyncIterator, Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from typing_extensions import Self

from ..errors import BrokerClosedError, ValidationError
from ..types import ConsumerOptions, FinishOutcome, TaskMessage

if TYPE_CHECKING:
    from .redis import RedisBroker


def _as_text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


async def _wait_event_or_timeout(event: asyncio.Event, timeout: float) -> bool:
    """Wait until ``event`` is set or ``timeout`` elapses without ``wait_for``."""
    if event.is_set():
        return True
    if timeout <= 0:
        return False
    wait_task = asyncio.create_task(event.wait())
    try:
        done, _ = await asyncio.wait(
            {wait_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
        )
        return bool(done)
    finally:
        if not wait_task.done():
            wait_task.cancel()


class RedisDelivery:
    """Redis lease token 保护的一次投递上下文。"""

    def __init__(
        self,
        broker: RedisBroker,
        message: TaskMessage,
        delivery_id: str,
        token: str,
        consumer_id: str,
        attempt: int,
        claimed_at: datetime,
        lease_until: datetime,
    ) -> None:
        self._broker, self._lease_token = broker, token
        self._lease_seconds = (lease_until - claimed_at).total_seconds()
        self.message, self.delivery_id, self.consumer_id, self.attempt = (
            message,
            delivery_id,
            consumer_id,
            attempt,
        )
        self.claimed_at, self.lease_until = claimed_at, lease_until

    async def ack(self) -> FinishOutcome:
        return await self._broker._finish(self, "ack")

    async def retry(
        self,
        *,
        reason: str | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome:
        return await self._broker._finish(
            self, "retry", reason, delay=delay, max_attempts=max_attempts
        )

    async def reject(
        self, *, reason: str, error: BaseException | None = None
    ) -> FinishOutcome:
        if not reason:
            raise ValidationError("reject 必须提供非空 reason")
        return await self._broker._finish(self, "reject", reason, error)

    async def extend_lease(self, *, seconds: float | None = None) -> datetime:
        self.lease_until = await self._broker._extend(self, seconds)
        return self.lease_until


class _RedisQueueReader:
    """Queue-level shared blocking XREADGROUP coordinator across worker slots."""

    def __init__(
        self,
        broker: RedisBroker,
        queue: str,
        *,
        poll_interval: float,
    ) -> None:
        self._broker = broker
        self.queue = queue
        self._poll_interval = max(0.0, poll_interval)
        self._reader_consumer_id = f"reader-{broker._id_factory()}"
        self._consumers: set[RedisConsumer] = set()
        self._waiters: deque[
            asyncio.Future[tuple[str, Mapping[Any, Any]] | None]
        ] = deque()
        self._ready_waiters: deque[asyncio.Future[None]] = deque()
        self._consumer_waiters: dict[
            RedisConsumer, asyncio.Future[tuple[str, Mapping[Any, Any]] | None]
        ] = {}
        self._ready_entries: deque[tuple[str, Mapping[Any, Any]]] = deque()
        self._wake_event = asyncio.Event()
        self._closed_event = asyncio.Event()
        self._closed = False
        self._task: asyncio.Task[None] | None = None
        broker._register_queue_reader(self)

    def has_ready_entries(self) -> bool:
        return bool(self._ready_entries)

    def pop_ready_entry(self) -> tuple[str, Mapping[Any, Any]] | None:
        return self._ready_entries.popleft() if self._ready_entries else None

    def attach(self, consumer: RedisConsumer) -> None:
        if not self._closed:
            self._consumers.add(consumer)

    async def detach(self, consumer: RedisConsumer) -> None:
        self._consumers.discard(consumer)
        waiter = self._consumer_waiters.pop(consumer, None)
        if waiter is not None and not waiter.done():
            waiter.set_result(None)
        if not self._consumers:
            await self.close()

    @staticmethod
    def _resolve_waiters(
        waiters: deque[asyncio.Future[Any]], *, error: BaseException | None = None
    ) -> None:
        while waiters:
            waiter = waiters.popleft()
            if not waiter.done():
                if error is not None:
                    waiter.set_exception(error)
                else:
                    waiter.set_result(None)

    @staticmethod
    def _prune_live_waiters(waiters: deque[asyncio.Future[Any]]) -> int:
        if not waiters:
            return 0
        kept: deque[asyncio.Future[Any]] = deque(w for w in waiters if not w.done())
        waiters.clear()
        waiters.extend(kept)
        return len(waiters)

    async def close(self, *, error: BaseException | None = None) -> None:
        if not self._closed:
            self._closed = True
            self._closed_event.set()
            self._wake_event.set()
            self._resolve_waiters(self._waiters, error=error)
            self._resolve_waiters(self._ready_waiters, error=error)
            self._consumer_waiters.clear()
            self._ready_entries.clear()
        task = self._task
        if task is not None and not task.done():
            task.cancel()
        if task is not None and task is not asyncio.current_task():
            with contextlib.suppress(asyncio.CancelledError, BrokerClosedError):
                await task
        self._broker._unregister_queue_reader(self)

    def _live_acquire_waiter_count(self) -> int:
        return self._prune_live_waiters(self._waiters)

    def _live_ready_waiter_count(self) -> int:
        return self._prune_live_waiters(self._ready_waiters)

    def _live_waiter_count(self) -> int:
        return self._live_acquire_waiter_count() + self._live_ready_waiter_count()

    def _pop_live_waiter(
        self,
    ) -> asyncio.Future[tuple[str, Mapping[Any, Any]] | None] | None:
        while self._waiters:
            waiter = self._waiters.popleft()
            if not waiter.done():
                return waiter
        return None

    def _notify_ready_waiters(self) -> None:
        self._resolve_waiters(self._ready_waiters)

    def _fail_waiters(self, exc: BaseException) -> None:
        self._resolve_waiters(self._waiters, error=exc)
        self._resolve_waiters(self._ready_waiters, error=exc)

    def _compute_block_ms(self) -> int:
        max_block_s = self._broker._blocking_read_timeout_seconds
        max_block_ms = max(1, round(max_block_s * 1000))
        if not self._broker._inline_maintenance_enabled(self.queue):
            return max_block_ms
        remaining = self._broker._maintenance.seconds_until_inline_maintenance(
            self.queue
        )
        if remaining <= 0:
            wait_s = min(max_block_s, max(self._poll_interval, 0.005))
        else:
            wait_s = min(max_block_s, remaining)
        return max(1, math.ceil(wait_s * 1000))

    async def wait_ready(self) -> None:
        """Wait until this queue has buffered or newly arrived ready entries."""
        if self._closed or self._ready_entries:
            return
        if self._task is None:
            self._task = asyncio.create_task(
                self._run(), name=f"taskqx:reader:{self.queue}"
            )
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[None] = loop.create_future()
        self._ready_waiters.append(waiter)
        self._wake_event.set()
        try:
            await waiter
        finally:
            if waiter.cancelled():
                with contextlib.suppress(ValueError):
                    self._ready_waiters.remove(waiter)

    async def acquire_entry(
        self, consumer: RedisConsumer
    ) -> tuple[str, Mapping[Any, Any]] | None:
        if self._closed or consumer._closed:
            return None
        if self._ready_entries:
            return self._ready_entries.popleft()
        if self._task is None:
            self._task = asyncio.create_task(
                self._run(), name=f"taskqx:reader:{self.queue}"
            )
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[tuple[str, Mapping[Any, Any]] | None] = (
            loop.create_future()
        )
        self._waiters.append(waiter)
        self._consumer_waiters[consumer] = waiter
        self._wake_event.set()
        try:
            return await waiter
        finally:
            self._consumer_waiters.pop(consumer, None)
            if waiter.cancelled():
                with contextlib.suppress(ValueError):
                    self._waiters.remove(waiter)

    async def _run(self) -> None:
        while not self._closed:
            waiting = self._live_waiter_count()
            if waiting == 0:
                self._wake_event.clear()
                waiting = self._live_waiter_count()
                if waiting == 0 and not self._closed:
                    await self._wake_event.wait()
                    continue
            if self._closed:
                return
            try:
                self._broker._ensure_open()
                if self._broker._maintenance.should_run_inline_maintenance(self.queue):
                    await self._broker._maintenance.run(self.queue, inline=True)
                if await self._broker.is_queue_paused(self.queue):
                    pause_sleep = max(self._poll_interval, 0.01)
                    await _wait_event_or_timeout(self._closed_event, pause_sleep)
                    continue
                if self._ready_entries:
                    while self._ready_entries:
                        waiter = self._pop_live_waiter()
                        if waiter is None:
                            break
                        waiter.set_result(self._ready_entries.popleft())
                    if self._ready_entries:
                        self._notify_ready_waiters()
                    continue
                live_acquire = self._live_acquire_waiter_count()
                live_ready = self._live_ready_waiter_count()
                if live_acquire + live_ready == 0:
                    continue
                block_ms = self._compute_block_ms()
                started_mono = time.monotonic()
                received = await self._broker._xreadgroup_with_group(
                    self.queue,
                    self._reader_consumer_id,
                    count=max(1, live_acquire),
                    block=block_ms,
                )
            except asyncio.CancelledError:
                raise
            except BrokerClosedError as exc:
                self._fail_waiters(exc)
                return
            except Exception as exc:  # noqa: BLE001 - propagate transient read/maintenance faults to waiting slots.
                self._fail_waiters(exc)
                continue

            if self._closed:
                return
            if received:
                _, entries = received[0]
                for entry_id, fields in entries:
                    waiter = self._pop_live_waiter()
                    item = (_as_text(entry_id), fields)
                    if waiter is not None:
                        waiter.set_result(item)
                    elif not self._closed:
                        self._ready_entries.append(item)
                if self._ready_entries:
                    self._notify_ready_waiters()
                continue

            # Guard against fake/mock clients whose xreadgroup returns [] immediately.
            expected_s = block_ms / 1000.0
            elapsed = time.monotonic() - started_mono
            if elapsed < expected_s * 0.5 and not self._closed:
                if self._poll_interval > 0:
                    sleep_s = min(self._poll_interval, expected_s - elapsed)
                    if sleep_s > 0:
                        await _wait_event_or_timeout(self._closed_event, sleep_s)
                else:
                    await asyncio.sleep(0)


class RedisConsumer:
    """Redis Stream Consumer Group 的异步投递迭代器。"""

    def __init__(
        self,
        broker: RedisBroker,
        queue: str,
        consumer_id: str,
        options: ConsumerOptions,
        *,
        coordinator: _RedisQueueReader | None = None,
    ) -> None:
        self._broker, self.queue, self.consumer_id, self.options = (
            broker,
            queue,
            consumer_id,
            options,
        )
        self._coordinator = coordinator
        self._closed = False
        self._closed_event = asyncio.Event()

    async def start(self) -> None:
        await self._broker.start()

    async def close(self) -> None:
        self._closed = True
        self._closed_event.set()
        if self._coordinator is not None:
            await self._coordinator.detach(self)

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def __aiter__(self) -> AsyncIterator[RedisDelivery]:
        return self

    async def _single_shot_claim(self) -> RedisDelivery | None:
        # Isolate single-shot _claim in its own task so Python 3.10's
        # asyncio.wait_for inside redis-py cannot swallow outer cancellation.
        claim_task = asyncio.create_task(
            self._broker._claim(
                self.queue, self.consumer_id, self.options.lease_seconds
            )
        )
        try:
            await asyncio.wait({claim_task})
        except asyncio.CancelledError:
            if not claim_task.done():
                claim_task.cancel()
                with contextlib.suppress(BaseException):
                    await claim_task
            elif not claim_task.cancelled():
                _ = claim_task.exception()
            raise
        return claim_task.result()

    async def _claim_once(self) -> RedisDelivery | None:
        if self._closed:
            raise StopAsyncIteration
        coordinator = self._coordinator
        if coordinator is not None and coordinator.has_ready_entries():
            self._broker._ensure_open()
            if self._broker._maintenance.should_run_inline_maintenance(self.queue):
                await self._broker._maintenance.run(self.queue, inline=True)
            if await self._broker.is_queue_paused(self.queue):
                return None
            while (item := coordinator.pop_ready_entry()) is not None:
                entry_id, fields = item
                delivery, throttled_reason, _ = await self._broker._claim_entry_outcome(
                    self.queue,
                    self.consumer_id,
                    self.options.lease_seconds,
                    entry_id,
                    fields,
                )
                if delivery is not None:
                    return delivery
                if throttled_reason in ("paused", "max_concurrency"):
                    return None
        return await self._single_shot_claim()

    async def __anext__(self) -> RedisDelivery:
        while not self._closed:
            if self._coordinator is not None:
                item = await self._coordinator.acquire_entry(self)
                if item is None:
                    break
                entry_id, fields = item
                delivery, throttled_reason, _ = await self._broker._claim_entry_outcome(
                    self.queue,
                    self.consumer_id,
                    self.options.lease_seconds,
                    entry_id,
                    fields,
                )
                if delivery is not None:
                    return delivery
                if throttled_reason == "max_concurrency":
                    delay = max(self.options.poll_interval, 0.02)
                    if await _wait_event_or_timeout(self._closed_event, delay):
                        break
                continue
            delivery = await self._single_shot_claim()
            if delivery is not None:
                return delivery
            if self._closed:
                break
            if self.options.poll_interval > 0:
                if await _wait_event_or_timeout(
                    self._closed_event, self.options.poll_interval
                ):
                    break
            else:
                await asyncio.sleep(0)
        raise StopAsyncIteration
