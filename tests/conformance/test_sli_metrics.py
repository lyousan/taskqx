"""Cross-backend SLI metrics conformance tests (queue_wait_duration & worker_in_flight)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from taskqx import (
    ConsumerOptions,
    HandlerTimeoutError,
    RedisBroker,
    RejectMessage,
    RetryableError,
    RetryPolicy,
    SQLiteBroker,
    TaskMessage,
)
from taskqx.types import utc_now

Broker = SQLiteBroker | RedisBroker


class _GaugeMetricsRecorder:
    def __init__(self) -> None:
        self.increments: list[tuple[str, int, dict[str, str]]] = []
        self.observations: list[tuple[str, float, dict[str, str]]] = []
        self.gauges: list[tuple[str, float, dict[str, str]]] = []

    async def increment(self, name: str, value: int = 1, **labels: str) -> None:
        self.increments.append((name, value, dict(labels)))

    async def observe(self, name: str, value: float, **labels: str) -> None:
        self.observations.append((name, value, dict(labels)))

    async def gauge(self, name: str, value: float, **labels: str) -> None:
        self.gauges.append((name, value, dict(labels)))


@pytest.fixture(params=("sqlite", pytest.param("redis", marks=pytest.mark.redis)))
async def broker_with_metrics(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[tuple[Broker, _GaugeMetricsRecorder]]:
    metrics = _GaugeMetricsRecorder()
    if request.param == "sqlite":
        async with SQLiteBroker(
            tmp_path / "conformance-sli.db", metrics=metrics
        ) as instance:
            yield instance, metrics
        return

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-conformance-sli-{uuid4()}"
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


@pytest.mark.asyncio
async def test_claim_emits_non_negative_queue_wait_duration_and_skips_unclaimed(
    broker_with_metrics: tuple[Broker, _GaugeMetricsRecorder],
) -> None:
    broker, metrics = broker_with_metrics
    await broker.submit(queue="jobs", payload={"kind": "immediate"})
    await asyncio.sleep(0.05)

    delivery = await broker.consumer("jobs").__anext__()
    await delivery.ack()

    wait_observations = [
        (value, labels)
        for name, value, labels in metrics.observations
        if name == "queue_wait_duration"
    ]
    assert len(wait_observations) == 1
    wait_value, wait_labels = wait_observations[0]
    assert isinstance(wait_value, float)
    assert wait_value >= 0.04
    assert wait_labels == {"queue": "jobs"}

    # Expired message must NOT emit queue_wait_duration when claim drops it.
    anchor = await broker.inspect_message(delivery.message.id)
    assert anchor is not None
    await broker.submit(
        queue="jobs",
        payload={"kind": "expired"},
        expires_at=anchor.created_at + timedelta(milliseconds=10),
    )
    await asyncio.sleep(0.03)
    consumer = broker.consumer("jobs", options=ConsumerOptions(poll_interval=0.002))
    await consumer.start()
    try:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(consumer.__anext__(), timeout=0.03)
    finally:
        await consumer.close()

    wait_observations_after = [
        value for name, value, _ in metrics.observations if name == "queue_wait_duration"
    ]
    assert len(wait_observations_after) == 1


@pytest.mark.asyncio
async def test_delayed_claim_wait_duration_excludes_scheduled_delay() -> None:
    metrics = _GaugeMetricsRecorder()
    now = [utc_now()]
    async with SQLiteBroker(clock=lambda: now[0], metrics=metrics) as broker:
        await broker.submit(
            queue="jobs", payload={"kind": "delayed"}, delay=timedelta(seconds=10)
        )
        now[0] += timedelta(seconds=10, milliseconds=250)
        delivery = await broker.consumer("jobs").__anext__()
        await delivery.ack()

        # Simulate backward clock skew between submit and claim: wait duration must stay >= 0.0.
        await broker.submit(queue="jobs", payload={"kind": "skew"})
        now[0] -= timedelta(seconds=2)
        skewed = await broker.consumer("jobs").__anext__()
        await skewed.ack()

    waits = [
        value for name, value, _ in metrics.observations if name == "queue_wait_duration"
    ]
    assert len(waits) == 2
    assert waits[0] == pytest.approx(0.25, abs=1e-6)
    assert waits[1] == 0.0 and isinstance(waits[1], float)


@pytest.mark.asyncio
async def test_worker_in_flight_gauge_balanced_across_normal_error_timeout_lease_lost_and_cancel(
    broker_with_metrics: tuple[Broker, _GaugeMetricsRecorder],
) -> None:
    broker, metrics = broker_with_metrics
    entered = asyncio.Event()
    release_concurrent = asyncio.Event()
    active = 0
    seen_concurrent = 0
    lease_lost_attempts = 0
    hung_started = asyncio.Event()

    async def handler(message: TaskMessage) -> None:
        nonlocal active, seen_concurrent, lease_lost_attempts
        kind = message.payload["kind"]
        if kind == "concurrent":
            active += 1
            seen_concurrent += 1
            if seen_concurrent == 2:
                entered.set()
            await release_concurrent.wait()
            active -= 1
            return
        if kind == "error_reject":
            raise RejectMessage("bad payload")
        if kind == "error_retry":
            raise RetryableError("transient")
        if kind == "timeout":
            await asyncio.Event().wait()
        if kind == "lease_lost":
            lease_lost_attempts += 1
            if lease_lost_attempts == 1:
                await asyncio.sleep(0.06)
            return
        if kind == "cancel":
            hung_started.set()
            await asyncio.Event().wait()

    # 1. Concurrency=2 -> peak worker_in_flight == 2.0, returns to 0.0.
    worker = broker.worker(
        "jobs",
        handler,
        concurrency=2,
        options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
    )
    await worker.start()
    try:
        await broker.submit(queue="jobs", payload={"kind": "concurrent"})
        await broker.submit(queue="jobs", payload={"kind": "concurrent"})
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        in_flight_values = [
            value for name, value, _ in metrics.gauges if name == "worker_in_flight"
        ]
        assert in_flight_values and max(in_flight_values) == 2.0
        release_concurrent.set()
        for _ in range(200):
            if (await broker.inspect("jobs")).acked_total == 2:
                break
            await asyncio.sleep(0.005)
    finally:
        release_concurrent.set()
        await worker.close(timeout=1.0)

    in_flight_after_normal = [
        (value, labels)
        for name, value, labels in metrics.gauges
        if name == "worker_in_flight"
    ]
    assert in_flight_after_normal[-1] == (0.0, {"queue": "jobs"})

    # 2. Handler errors (RetryableError + RejectMessage) & HandlerTimeoutError.
    before_err_count = len(in_flight_after_normal)
    worker_err = broker.worker(
        "jobs",
        handler,
        concurrency=1,
        handler_timeout=0.03,
        retry_policy=RetryPolicy(max_attempts=1),
        options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
    )
    await worker_err.start()
    try:
        await broker.submit(queue="jobs", payload={"kind": "error_reject"})
        await broker.submit(queue="jobs", payload={"kind": "error_retry"})
        await broker.submit(queue="jobs", payload={"kind": "timeout"})
        for _ in range(300):
            if (await broker.inspect("jobs")).dead_letters == 3:
                break
            await asyncio.sleep(0.005)
        assert (await broker.inspect("jobs")).dead_letters == 3
    finally:
        await worker_err.close()

    in_flight_after_errors = [
        value for name, value, _ in metrics.gauges if name == "worker_in_flight"
    ]
    assert len(in_flight_after_errors) > before_err_count
    assert 1.0 in in_flight_after_errors[before_err_count:]
    assert in_flight_after_errors[-1] == 0.0

    # 3. LeaseLostError during terminal ack.
    before_lease_count = len(in_flight_after_errors)
    worker_lease = broker.worker(
        "jobs",
        handler,
        concurrency=1,
        heartbeat_seconds=10.0,
        options=ConsumerOptions(lease_seconds=0.02, poll_interval=0.002),
    )
    await worker_lease.start()
    try:
        await broker.submit(queue="jobs", payload={"kind": "lease_lost"})
        for _ in range(300):
            if (await broker.inspect("jobs")).acked_total == 3:
                break
            await asyncio.sleep(0.005)
        assert (await broker.inspect("jobs")).acked_total == 3
        assert lease_lost_attempts >= 2
    finally:
        await worker_lease.close()

    in_flight_after_lease = [
        value for name, value, _ in metrics.gauges if name == "worker_in_flight"
    ]
    assert len(in_flight_after_lease) > before_lease_count
    assert 1.0 in in_flight_after_lease[before_lease_count:]
    assert in_flight_after_lease[-1] == 0.0

    # 4. External asyncio.CancelledError while handler is active.
    runner = asyncio.create_task(
        broker.run(
            "jobs",
            handler,
            concurrency=1,
            options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
        )
    )
    await broker.submit(queue="jobs", payload={"kind": "cancel"})
    await asyncio.wait_for(hung_started.wait(), timeout=2.0)
    assert [
        value for name, value, _ in metrics.gauges if name == "worker_in_flight"
    ][-1] == 1.0
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner

    final_in_flight = [
        (value, labels)
        for name, value, labels in metrics.gauges
        if name == "worker_in_flight"
    ]
    assert final_in_flight[-1] == (0.0, {"queue": "jobs"})
    assert all(
        labels == {"queue": "jobs"}
        for name, _, labels in metrics.gauges
        if name == "worker_in_flight"
    )
    # Ensure HandlerTimeoutError import used cleanly for type reference.
    assert issubclass(HandlerTimeoutError, RetryableError)
