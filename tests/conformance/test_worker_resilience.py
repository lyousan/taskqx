"""Cross-backend conformance tests for TaskWorker resilience, timeouts, and shutdown."""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    ConsumerOptions,
    FinishOutcome,
    QueueConfig,
    RedisBroker,
    RejectMessage,
    RetryableError,
    RetryPolicy,
    SQLiteBroker,
    TaskBroker,
    TaskConsumer,
    TaskDelivery,
    TaskMessage,
    TaskWorker,
    ValidationError,
)

Broker = SQLiteBroker | RedisBroker


class _MetricsRecorder:
    def __init__(self) -> None:
        self.counters: dict[str, int] = {}
        self.observations: list[tuple[str, float, dict[str, str]]] = []

    async def increment(self, name: str, value: int = 1, **labels: str) -> None:
        del labels
        self.counters[name] = self.counters.get(name, 0) + value

    async def observe(self, name: str, value: float, **labels: str) -> None:
        self.observations.append((name, value, dict(labels)))


@pytest.fixture(params=("sqlite", pytest.param("redis", marks=pytest.mark.redis)))
async def broker_with_metrics(
    request: pytest.FixtureRequest, tmp_path
) -> AsyncIterator[tuple[Broker, _MetricsRecorder]]:
    metrics = _MetricsRecorder()
    if request.param == "sqlite":
        async with SQLiteBroker(
            tmp_path / "worker-resilience.db", metrics=metrics
        ) as instance:
            yield instance, metrics
        return

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-resilience-{uuid4()}"
    redis_instance = RedisBroker.from_url(
        namespace=namespace, metrics=metrics, pending_recovery_seconds=0.0
    )
    await redis_instance.start()
    try:
        yield redis_instance, metrics
    finally:
        await redis_instance.close()
        from redis.asyncio import Redis

        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
            if keys:
                await cleanup.delete(*keys)
        finally:
            await cleanup.aclose()


async def _wait_for_stats(
    broker: Broker, queue: str, *, acked: int, dead_letters: int
) -> None:
    for _ in range(400):
        stats = await broker.inspect(queue)
        if stats.acked_total == acked and stats.dead_letters == dead_letters:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(
        f"queue {queue!r} did not reach acked={acked}, dead_letters={dead_letters}: "
        f"{await broker.inspect(queue)}"
    )


@pytest.mark.asyncio
async def test_worker_isolates_lease_lost_across_ack_retry_reject_and_counts_once(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, metrics = broker_with_metrics
    seen_attempts: dict[str, list[int]] = {}
    secret_marker = "super-secret-payload-never-log"
    secret_meta = "super-secret-metadata-never-log"

    async def handler(message: TaskMessage) -> None:
        kind = message.payload["kind"]
        attempt = len(seen_attempts.get(kind, [])) + 1
        seen_attempts.setdefault(kind, []).append(attempt)
        # First attempt outlives the short lease (0.02s) before finalizing.
        if kind in {"ack_lost", "retry_lost", "reject_lost"} and attempt == 1:
            await asyncio.sleep(0.06)
        if kind == "retry_lost":
            if attempt == 1:
                raise RetryableError("lost during retry")
            return
        if kind == "reject_lost":
            raise RejectMessage("lost during reject")

    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    worker = broker.worker(
        "jobs",
        handler,
        concurrency=1,
        options=ConsumerOptions(lease_seconds=0.02, poll_interval=0.002),
        heartbeat_seconds=10.0,
        retry_policy=RetryPolicy(max_attempts=3),
    )
    await worker.start()
    try:
        for kind in ("ack_lost", "retry_lost", "reject_lost", "healthy_after"):
            await broker.submit(
                queue="jobs",
                payload={"kind": kind, "secret": secret_marker},
                metadata={"token": secret_meta},
            )
        await _wait_for_stats(broker, "jobs", acked=3, dead_letters=1)
    finally:
        await worker.close()

    assert metrics.counters.get("lease_lost_total") == 3
    assert seen_attempts["healthy_after"] == [1]
    assert secret_marker not in caplog.text
    assert secret_meta not in caplog.text
    lease_lost_logs = [
        r
        for r in caplog.records
        if r.name == "taskqx.worker"
        and r.levelno == logging.WARNING
        and r.__dict__.get("outcome") == "lease_lost"
    ]
    assert [r.__dict__.get("action") for r in lease_lost_logs] == [
        "ack",
        "retry",
        "reject",
    ]


@pytest.mark.asyncio
async def test_direct_delivery_lease_lost_emits_exact_metric_once(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    from taskqx import LeaseLostError

    broker, metrics = broker_with_metrics
    await broker.submit(queue="jobs", payload={"kind": "direct"})
    delivery = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=0.02)
    ).__anext__()
    await asyncio.sleep(0.05)
    with pytest.raises(LeaseLostError):
        await delivery.ack()
    assert metrics.counters.get("lease_lost_total") == 1


class _FaultyDeliveryProxy:
    def __init__(
        self,
        inner: TaskDelivery,
        *,
        on_action: Callable[[str, TaskDelivery], BaseException | None],
    ) -> None:
        self._inner = inner
        self._on_action = on_action
        self.message = inner.message
        self.delivery_id = inner.delivery_id
        self.consumer_id = inner.consumer_id
        self.attempt = inner.attempt
        self.claimed_at = inner.claimed_at
        self.lease_until = inner.lease_until

    async def ack(self) -> FinishOutcome:
        if (err := self._on_action("ack", self._inner)) is not None:
            raise err
        return await self._inner.ack()

    async def retry(
        self,
        *,
        reason: str | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome:
        if (err := self._on_action("retry", self._inner)) is not None:
            raise err
        return await self._inner.retry(
            reason=reason, delay=delay, max_attempts=max_attempts
        )

    async def reject(
        self, *, reason: str, error: BaseException | None = None
    ) -> FinishOutcome:
        if (err := self._on_action("reject", self._inner)) is not None:
            raise err
        return await self._inner.reject(reason=reason, error=error)

    async def extend_lease(self, *, seconds: float | None = None) -> datetime:
        if (err := self._on_action("extend_lease", self._inner)) is not None:
            raise err
        until = await self._inner.extend_lease(seconds=seconds)
        self.lease_until = until
        return until


class _FaultyConsumerProxy:
    def __init__(
        self,
        inner: TaskConsumer,
        *,
        on_claim: Callable[[], BaseException | None],
        on_action: Callable[[str, TaskDelivery], BaseException | None],
    ) -> None:
        self._inner = inner
        self._on_claim = on_claim
        self._on_action = on_action

    async def start(self) -> None:
        await self._inner.start()

    async def close(self) -> None:
        await self._inner.close()

    def __aiter__(self) -> AsyncIterator[TaskDelivery]:
        return self

    async def __anext__(self) -> TaskDelivery:
        if (err := self._on_claim()) is not None:
            raise err
        delivery = await self._inner.__anext__()
        return _FaultyDeliveryProxy(delivery, on_action=self._on_action)


class _FaultyBrokerProxy:
    def __init__(
        self,
        inner: Broker,
        *,
        on_claim: Callable[[], BaseException | None] | None = None,
        on_action: Callable[[str, TaskDelivery], BaseException | None] | None = None,
    ) -> None:
        self._inner = inner
        self.metrics = inner.metrics
        self._on_claim = on_claim or (lambda: None)
        self._on_action = on_action or (lambda _a, _d: None)

    def consumer(
        self,
        queue: str,
        *,
        consumer_id: str | None = None,
        options: ConsumerOptions | None = None,
    ) -> TaskConsumer:
        return _FaultyConsumerProxy(
            self._inner.consumer(queue, consumer_id=consumer_id, options=options),
            on_claim=self._on_claim,
            on_action=self._on_action,
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


@pytest.mark.asyncio
async def test_worker_does_not_fake_ack_or_crash_on_transient_terminal_errors(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, metrics = broker_with_metrics
    failed_once: set[str] = set()
    secret_marker = "secret-terminal-payload"
    secret_meta = "secret-terminal-meta"

    def inject_terminal_fault(action: str, delivery: TaskDelivery) -> BaseException | None:
        kind = delivery.message.payload["kind"]
        if (
            action in {"ack", "retry", "reject"}
            and kind.endswith("_err")
            and kind not in failed_once
        ):
            failed_once.add(kind)
            return ConnectionError(f"transient {action} disconnect")
        return None

    proxy: TaskBroker = _FaultyBrokerProxy(broker, on_action=inject_terminal_fault)  # type: ignore[assignment]
    seen_attempts: dict[str, list[int]] = {}

    async def handler(message: TaskMessage) -> None:
        kind = message.payload["kind"]
        attempt = len(seen_attempts.get(kind, [])) + 1
        seen_attempts.setdefault(kind, []).append(attempt)
        if kind == "retry_err" and attempt == 1:
            raise RetryableError("retry after transient finish failure")
        if kind == "reject_err":
            raise RejectMessage("reject after transient finish failure")

    caplog.set_level(logging.ERROR, logger="taskqx.worker")
    worker = TaskWorker(
        proxy,
        "jobs",
        handler,
        concurrency=1,
        options=ConsumerOptions(lease_seconds=0.03, poll_interval=0.002),
        heartbeat_seconds=10.0,
        retry_policy=RetryPolicy(max_attempts=3),
    )
    await worker.start()
    try:
        for kind in ("ack_err", "retry_err", "reject_err", "healthy"):
            await broker.submit(
                queue="jobs",
                payload={"kind": kind, "secret": secret_marker},
                metadata={"token": secret_meta},
            )
        await _wait_for_stats(broker, "jobs", acked=3, dead_letters=1)
    finally:
        await worker.close()

    assert seen_attempts["ack_err"] == [1, 2]
    assert seen_attempts["retry_err"] == [1, 2]
    assert seen_attempts["reject_err"] == [1, 2]
    assert seen_attempts["healthy"] == [1]
    assert (await broker.inspect("jobs")).reclaimed_total >= 3
    processing_durations = [
        name for name, _, _ in metrics.observations if name == "processing_duration"
    ]
    assert len(processing_durations) == 3
    assert secret_marker not in caplog.text
    assert secret_meta not in caplog.text
    error_logs = [
        r
        for r in caplog.records
        if r.name == "taskqx.worker"
        and r.levelno == logging.ERROR
        and r.__dict__.get("outcome") == "failed"
    ]
    assert [r.__dict__.get("action") for r in error_logs] == ["ack", "retry", "reject"]
    assert all(r.exc_info is not None for r in error_logs)


@pytest.mark.asyncio
async def test_worker_recovers_from_transient_claim_errors_with_backoff(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, _ = broker_with_metrics
    failures_remaining = 4

    def inject_claim_fault() -> BaseException | None:
        nonlocal failures_remaining
        if failures_remaining > 0:
            failures_remaining -= 1
            return ConnectionError("transient claim outage")
        return None

    proxy: TaskBroker = _FaultyBrokerProxy(broker, on_claim=inject_claim_fault)  # type: ignore[assignment]
    processed = asyncio.Event()
    received: list[str] = []

    async def handler(message: TaskMessage) -> None:
        received.append(message.payload["id"])
        processed.set()

    await broker.submit(queue="jobs", payload={"id": "after-outage"})
    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    worker = TaskWorker(
        proxy,
        "jobs",
        handler,
        concurrency=1,
        options=ConsumerOptions(poll_interval=0.002),
    )
    runner = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(processed.wait(), timeout=3.0)
        assert not runner.done()
    finally:
        await worker.close()
        await runner

    assert received == ["after-outage"]
    assert (await broker.inspect("jobs")).acked_total == 1
    claim_warnings = [
        r
        for r in caplog.records
        if r.name == "taskqx.worker"
        and r.levelno == logging.WARNING
        and r.__dict__.get("action") == "claim"
    ]
    assert len(claim_warnings) == 4
    delays = [float(r.__dict__["retry_delay"]) for r in claim_warnings]
    assert all(delay > 0 for delay in delays)
    # Consecutive attempts increase overall until cap (attempt 4 > attempt 1 even with jitter).
    assert delays[3] > delays[0]


@pytest.mark.asyncio
async def test_worker_exits_immediately_on_broker_closed_error(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    from taskqx import BrokerClosedError

    broker, _ = broker_with_metrics
    claim_calls = 0

    def raise_closed() -> BaseException | None:
        nonlocal claim_calls
        claim_calls += 1
        return BrokerClosedError("broker closed")

    proxy: TaskBroker = _FaultyBrokerProxy(broker, on_claim=raise_closed)  # type: ignore[assignment]

    async def handler(_message: TaskMessage) -> None:
        pass

    worker = TaskWorker(proxy, "jobs", handler, concurrency=1)
    with pytest.raises(BrokerClosedError):
        await asyncio.wait_for(worker.run(), timeout=1.0)
    assert claim_calls == 1


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_broker_worker_recovers_from_redis_client_disconnect(
    caplog: pytest.LogCaptureFixture,
) -> None:
    pytest.importorskip("redis.asyncio")
    from redis.asyncio import Redis

    namespace = f"taskqx-redis-proxy-{uuid4()}"
    real_redis = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    xread_failures = 3

    class _RedisDisconnectProxy:
        def __init__(self, client: Redis) -> None:
            self._client = client

        async def xreadgroup(self, *args: Any, **kwargs: Any) -> Any:
            nonlocal xread_failures
            if xread_failures > 0:
                xread_failures -= 1
                raise ConnectionError("redis blip during xreadgroup")
            return await self._client.xreadgroup(*args, **kwargs)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._client, name)

    broker = RedisBroker(_RedisDisconnectProxy(real_redis), namespace=namespace)
    await broker.start()
    processed = asyncio.Event()
    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    try:
        await broker.submit(queue="jobs", payload={"ok": True})

        async def mark_processed(_msg: TaskMessage) -> None:
            processed.set()

        worker = broker.worker(
            "jobs",
            mark_processed,
            options=ConsumerOptions(poll_interval=0.002),
        )
        runner = asyncio.create_task(worker.run())
        try:
            await asyncio.wait_for(processed.wait(), timeout=3.0)
        finally:
            await worker.close()
            await runner
        assert (await broker.inspect("jobs")).acked_total == 1
        assert any(
            r.name == "taskqx.worker"
            and r.levelno == logging.WARNING
            and r.__dict__.get("action") == "claim"
            for r in caplog.records
        )
    finally:
        await broker.close()
        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
            if keys:
                await cleanup.delete(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
async def test_worker_heartbeat_recovers_from_transient_errors_and_keeps_lease(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker, _ = broker_with_metrics
    extend_failures = 2
    extend_attempts = 0
    secret_marker = "secret-hb-payload"

    def inject_hb_fault(action: str, _delivery: TaskDelivery) -> BaseException | None:
        nonlocal extend_failures, extend_attempts
        if action == "extend_lease":
            extend_attempts += 1
            if extend_failures > 0:
                extend_failures -= 1
                return ConnectionError("transient heartbeat disconnect")
        return None

    proxy: TaskBroker = _FaultyBrokerProxy(broker, on_action=inject_hb_fault)  # type: ignore[assignment]
    completed = asyncio.Event()

    async def long_handler(_message: TaskMessage) -> None:
        await asyncio.sleep(0.24)
        completed.set()

    await broker.submit(queue="jobs", payload={"secret": secret_marker})
    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    worker = TaskWorker(
        proxy,
        "jobs",
        long_handler,
        concurrency=1,
        options=ConsumerOptions(lease_seconds=0.14, poll_interval=0.002),
        heartbeat_seconds=0.025,
    )
    runner = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(completed.wait(), timeout=2.0)
    finally:
        await worker.close()
        await runner

    stats = await broker.inspect("jobs")
    assert stats.acked_total == 1
    assert stats.reclaimed_total == 0
    assert extend_attempts >= 3
    assert secret_marker not in caplog.text
    hb_warnings = [
        r
        for r in caplog.records
        if r.name == "taskqx.worker"
        and r.levelno == logging.WARNING
        and r.__dict__.get("action") == "extend_lease"
    ]
    assert len(hb_warnings) == 2
    assert all(r.__dict__.get("outcome") == "retry" for r in hb_warnings)


@pytest.mark.parametrize(
    "bad_timeout",
    [0, 0.0, -1, -0.1, timedelta(0), timedelta(seconds=-1), float("nan"), float("inf"), True],
)
def test_handler_timeout_rejects_invalid_values(bad_timeout: Any) -> None:
    with pytest.raises(ValidationError):
        QueueConfig(handler_timeout=bad_timeout)

    async def dummy(_msg: TaskMessage) -> None:
        pass

    broker = SQLiteBroker()
    with pytest.raises(ValidationError):
        TaskWorker(broker, "jobs", dummy, concurrency=1, handler_timeout=bad_timeout)


@pytest.mark.asyncio
async def test_handler_timeout_priority_queue_config_vs_worker_override(tmp_path) -> None:
    config = QueueConfig(handler_timeout=timedelta(seconds=0.04))
    async with SQLiteBroker(
        tmp_path / "timeout-priority.db", queues={"jobs": config}
    ) as broker:
        # 1. QueueConfig applies when worker() omits handler_timeout.
        cancelled_from_config = asyncio.Event()

        async def slow_handler(_msg: TaskMessage) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled_from_config.set()
                raise

        worker_default = broker.worker(
            "jobs",
            slow_handler,
            retry_policy=RetryPolicy(max_attempts=1),
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker_default.start()
        try:
            await broker.submit(queue="jobs", payload={"case": "config"})
            await asyncio.wait_for(cancelled_from_config.wait(), timeout=1.0)
            await _wait_for_stats(broker, "jobs", acked=0, dead_letters=1)
        finally:
            await worker_default.close()

    # 2. Explicit worker() handler_timeout overrides QueueConfig (even a longer QueueConfig).
    long_config = QueueConfig(handler_timeout=timedelta(seconds=30))
    async with SQLiteBroker(
        tmp_path / "timeout-override.db", queues={"jobs": long_config}
    ) as broker:
        cancelled_from_override = asyncio.Event()

        async def slow_handler_2(_msg: TaskMessage) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled_from_override.set()
                raise

        worker_override = broker.worker(
            "jobs",
            slow_handler_2,
            handler_timeout=0.03,
            retry_policy=RetryPolicy(max_attempts=1),
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker_override.start()
        try:
            await broker.submit(queue="jobs", payload={"case": "override"})
            await asyncio.wait_for(cancelled_from_override.wait(), timeout=1.0)
            await _wait_for_stats(broker, "jobs", acked=0, dead_letters=1)
        finally:
            await worker_override.close()


@pytest.mark.asyncio
async def test_worker_handler_timeout_cancels_stops_heartbeat_and_follows_retry_policy(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    from taskqx import HandlerTimeoutError

    broker, _ = broker_with_metrics
    extend_events: list[tuple[str, float]] = []
    attempt_count = 0
    cleanup_count = 0

    def track_actions(action: str, delivery: TaskDelivery) -> BaseException | None:
        if action == "extend_lease":
            extend_events.append((delivery.message.payload["kind"], asyncio.get_running_loop().time()))
        return None

    proxy: TaskBroker = _FaultyBrokerProxy(broker, on_action=track_actions)  # type: ignore[assignment]
    timed_out_at: list[float] = []

    async def handler(message: TaskMessage) -> None:
        nonlocal attempt_count, cleanup_count
        kind = message.payload["kind"]
        if kind == "hang_retry":
            attempt_count += 1
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cleanup_count += 1
                timed_out_at.append(asyncio.get_running_loop().time())
                raise
        if kind == "hang_reject":
            await asyncio.Event().wait()

    # Phase 1: retryable timeout (default) -> 2 attempts -> DLQ, heartbeat stops on timeout.
    worker = TaskWorker(
        proxy,
        "jobs",
        handler,
        concurrency=1,
        handler_timeout=timedelta(milliseconds=45),
        heartbeat_seconds=0.015,
        options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
        retry_policy=RetryPolicy.fixed(delay=0.01, max_attempts=2),
    )
    await worker.start()
    try:
        await broker.submit(queue="jobs", payload={"kind": "hang_retry"})
        await broker.submit(queue="jobs", payload={"kind": "fast_ok"})
        await _wait_for_stats(broker, "jobs", acked=1, dead_letters=1)
    finally:
        await worker.close()

    assert attempt_count == 2
    assert cleanup_count == 2
    letters = await broker.admin.list_dead_letters("jobs")
    assert len(letters) == 1
    assert "HandlerTimeoutError" in (letters[0].reason or "")

    # Confirm heartbeat ran at least once before timeout and stopped after the 2nd timeout.
    hang_extends = [ts for kind, ts in extend_events if kind == "hang_retry"]
    assert len(hang_extends) >= 2
    assert max(hang_extends) <= timed_out_at[-1] + 0.02

    # Phase 2: reject_on=(TimeoutError,) sends timeout straight to DLQ on attempt 1.
    reject_worker = broker.worker(
        "reject-jobs",
        handler,
        concurrency=1,
        handler_timeout=0.03,
        retry_policy=RetryPolicy(max_attempts=3, reject_on=(TimeoutError,)),
        options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
    )
    await reject_worker.start()
    try:
        await broker.submit(queue="reject-jobs", payload={"kind": "hang_reject"})
        await _wait_for_stats(broker, "reject-jobs", acked=0, dead_letters=1)
    finally:
        await reject_worker.close()

    reject_letters = await broker.admin.list_dead_letters("reject-jobs")
    assert len(reject_letters) == 1
    assert reject_letters[0].attempt == 1
    assert reject_letters[0].source == "reject"
    assert reject_letters[0].error_type == HandlerTimeoutError.__name__


@pytest.mark.parametrize("bad_timeout", [-1, -0.01, timedelta(seconds=-1), float("nan"), True])
@pytest.mark.asyncio
async def test_shutdown_timeout_rejects_invalid_values(bad_timeout: Any) -> None:
    async def dummy(_msg: TaskMessage) -> None:
        pass

    async with SQLiteBroker() as broker:
        worker = broker.worker("jobs", dummy)
        with pytest.raises(ValidationError):
            await worker.close(timeout=bad_timeout)
        with pytest.raises(ValidationError):
            await worker.run(shutdown_timeout=bad_timeout)
        with pytest.raises(ValidationError):
            await worker.run(handle_signals="yes")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_worker_close_drains_inflight_within_timeout_and_stops_claiming(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    broker, _ = broker_with_metrics
    started = asyncio.Event()
    release = asyncio.Event()
    handled: list[int] = []

    async def handler(message: TaskMessage) -> None:
        handled.append(message.payload["id"])
        started.set()
        await release.wait()

    for idx in (1, 2, 3):
        await broker.submit(queue="jobs", payload={"id": idx})

    worker = broker.worker(
        "jobs",
        handler,
        concurrency=1,
        options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
    )
    await worker.start()
    await asyncio.wait_for(started.wait(), timeout=2.0)

    async def release_soon() -> None:
        await asyncio.sleep(0.03)
        release.set()

    releaser = asyncio.create_task(release_soon())
    try:
        await worker.close(timeout=timedelta(seconds=1.0))
    finally:
        await releaser

    stats = await broker.inspect("jobs")
    assert handled == [1]
    assert stats.acked_total == 1
    assert stats.ready == 2
    assert stats.leased == 0


@pytest.mark.asyncio
async def test_worker_close_cancels_remaining_after_timeout_without_fake_ack(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    broker, _ = broker_with_metrics
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def hung_handler(_message: TaskMessage) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    await broker.submit(queue="jobs", payload={"id": 1})
    worker = broker.worker(
        "jobs",
        hung_handler,
        concurrency=1,
        options=ConsumerOptions(lease_seconds=0.08, poll_interval=0.002),
        heartbeat_seconds=0.02,
    )
    runner = asyncio.create_task(worker.run())
    await asyncio.wait_for(started.wait(), timeout=2.0)

    await worker.close(timeout=0.04)
    await asyncio.wait_for(runner, timeout=1.0)
    assert cancelled.is_set()

    stats_immediately = await broker.inspect("jobs")
    assert stats_immediately.acked_total == 0

    await asyncio.sleep(0.10)
    reclaimed = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=1.0)
    ).__anext__()
    assert reclaimed.attempt == 2
    await reclaimed.ack()


@pytest.mark.asyncio
async def test_broker_run_handles_signals_for_drain_and_timeout_cancellation(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    broker, _ = broker_with_metrics
    orig_sigterm = signal.getsignal(signal.SIGTERM)
    orig_sigint = signal.getsignal(signal.SIGINT)

    # 1. SIGTERM drains fast in-flight handler cleanly within shutdown_timeout.
    started_drain = asyncio.Event()
    release_drain = asyncio.Event()

    async def drain_handler(_message: TaskMessage) -> None:
        started_drain.set()
        await release_drain.wait()

    await broker.submit(queue="drain-q", payload={"id": 1})
    runner_drain = asyncio.create_task(
        broker.run(
            "drain-q",
            drain_handler,
            options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
            shutdown_timeout=0.5,
            handle_signals=True,
        )
    )
    await asyncio.wait_for(started_drain.wait(), timeout=2.0)
    signal.raise_signal(signal.SIGTERM)
    await asyncio.sleep(0.02)
    release_drain.set()
    await asyncio.wait_for(runner_drain, timeout=1.0)
    assert (await broker.inspect("drain-q")).acked_total == 1
    assert signal.getsignal(signal.SIGTERM) is orig_sigterm
    assert signal.getsignal(signal.SIGINT) is orig_sigint

    # 2. SIGINT cancels hung handler after shutdown_timeout without fake ACK.
    started_hung = asyncio.Event()
    cancelled_hung = asyncio.Event()

    async def hung_handler(_message: TaskMessage) -> None:
        started_hung.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled_hung.set()
            raise

    await broker.submit(queue="timeout-q", payload={"id": 2})
    runner_hung = asyncio.create_task(
        broker.run(
            "timeout-q",
            hung_handler,
            options=ConsumerOptions(lease_seconds=0.08, poll_interval=0.002),
            shutdown_timeout=0.04,
            handle_signals=True,
        )
    )
    await asyncio.wait_for(started_hung.wait(), timeout=2.0)
    signal.raise_signal(signal.SIGINT)
    await asyncio.wait_for(runner_hung, timeout=1.0)
    assert cancelled_hung.is_set()
    assert (await broker.inspect("timeout-q")).acked_total == 0
    assert signal.getsignal(signal.SIGTERM) is orig_sigterm
    assert signal.getsignal(signal.SIGINT) is orig_sigint

    await asyncio.sleep(0.10)
    reclaimed = await broker.consumer(
        "timeout-q", options=ConsumerOptions(lease_seconds=1.0)
    ).__anext__()
    assert reclaimed.attempt == 2
    await reclaimed.ack()


@pytest.mark.asyncio
async def test_heartbeat_stops_on_lease_lost_without_double_counting(
    broker_with_metrics: tuple[Broker, _MetricsRecorder],
) -> None:
    from taskqx import LeaseLostError

    broker, metrics = broker_with_metrics
    extend_calls = 0

    def inject_hb_lease_lost(
        action: str, _delivery: TaskDelivery
    ) -> BaseException | None:
        nonlocal extend_calls
        if action == "extend_lease":
            extend_calls += 1
            return LeaseLostError("stolen lease")
        return None

    proxy: TaskBroker = _FaultyBrokerProxy(broker, on_action=inject_hb_lease_lost)  # type: ignore[assignment]
    finished = asyncio.Event()

    async def handler(_message: TaskMessage) -> None:
        await asyncio.sleep(0.08)
        finished.set()

    await broker.submit(queue="jobs", payload={"kind": "hb-lost"}, max_attempts=1)
    worker = TaskWorker(
        proxy,
        "jobs",
        handler,
        concurrency=1,
        options=ConsumerOptions(lease_seconds=0.03, poll_interval=0.002),
        heartbeat_seconds=0.015,
    )
    await worker.start()
    try:
        await asyncio.wait_for(finished.wait(), timeout=2.0)
        await _wait_for_stats(broker, "jobs", acked=0, dead_letters=1)
    finally:
        await worker.close()

    assert extend_calls == 1
    assert metrics.counters.get("lease_lost_total") == 1


@pytest.mark.asyncio
async def test_custom_broker_plain_lease_lost_emits_metric_once(tmp_path) -> None:
    from taskqx import LeaseLostError

    metrics = _MetricsRecorder()
    async with SQLiteBroker(
        tmp_path / "custom-lease-lost.db", metrics=metrics
    ) as broker:
        failed_once = False

        def raise_plain_lease_lost(
            action: str, _delivery: TaskDelivery
        ) -> BaseException | None:
            nonlocal failed_once
            if action == "ack" and not failed_once:
                failed_once = True
                return LeaseLostError("custom broker lease lost")
            return None

        proxy: TaskBroker = _FaultyBrokerProxy(broker, on_action=raise_plain_lease_lost)  # type: ignore[assignment]
        await broker.submit(queue="jobs", payload={"kind": "custom"})
        worker = TaskWorker(
            proxy,
            "jobs",
            lambda _m: None,
            concurrency=1,
            options=ConsumerOptions(lease_seconds=0.02, poll_interval=0.002),
            heartbeat_seconds=10.0,
        )
        await worker.start()
        try:
            await _wait_for_stats(broker, "jobs", acked=1, dead_letters=0)
        finally:
            await worker.close()

        assert metrics.counters.get("lease_lost_total") == 1


@pytest.mark.asyncio
async def test_inner_timeout_error_not_misclassified_and_broker_run_timeout_works(
    tmp_path,
) -> None:
    from taskqx import HandlerTimeoutError

    async with SQLiteBroker(tmp_path / "inner-timeout.db") as broker:
        async def inner_timeout_handler(_msg: TaskMessage) -> None:
            raise TimeoutError("upstream socket timed out")

        await broker.submit(queue="inner-q", payload={})
        worker = broker.worker(
            "inner-q",
            inner_timeout_handler,
            handler_timeout=1.0,
            retry_policy=RetryPolicy(max_attempts=1),
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await _wait_for_stats(broker, "inner-q", acked=0, dead_letters=1)
        finally:
            await worker.close()
        letters = await broker.admin.list_dead_letters("inner-q")
        assert len(letters) == 1
        assert not (letters[0].reason or "").startswith(HandlerTimeoutError.__name__)

        # Also exercise broker.run(..., handler_timeout=...) directly.
        async def hung(_msg: TaskMessage) -> None:
            await asyncio.Event().wait()

        await broker.submit(queue="run-timeout-q", payload={})
        runner = asyncio.create_task(
            broker.run(
                "run-timeout-q",
                hung,
                handler_timeout=0.03,
                retry_policy=RetryPolicy(max_attempts=1),
                options=ConsumerOptions(poll_interval=0.002),
            )
        )
        try:
            await _wait_for_stats(broker, "run-timeout-q", acked=0, dead_letters=1)
        finally:
            runner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await runner


