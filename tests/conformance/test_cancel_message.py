"""Persistent cancel_message contract across SQLite and Redis."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from taskqx import (
    BrokerClosedError,
    BrokerEvent,
    CancelResult,
    ConsumerOptions,
    FinishOutcome,
    MessageStatus,
    RedisBroker,
    SQLiteBroker,
    TaskMessage,
    TaskqxEvent,
    ValidationError,
)
from taskqx.middleware import Middleware
from taskqx.types import utc_now

Broker = SQLiteBroker | RedisBroker


@pytest.fixture(params=("sqlite", pytest.param("redis", marks=pytest.mark.redis)))
async def broker(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[Broker]:
    if request.param == "sqlite":
        async with SQLiteBroker(tmp_path / "conformance-cancel.db") as instance:
            yield instance
        return

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-conformance-cancel-{uuid4()}"
    redis_instance = RedisBroker.from_url(namespace=namespace)
    await redis_instance.start()
    try:
        yield redis_instance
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
async def test_cancel_ready_and_delayed_prevents_claim_and_expiry(
    broker: Broker,
) -> None:
    anchor_sub = await broker.submit(queue="jobs", payload={"kind": "anchor"})
    anchor_msg = await broker.inspect_message(anchor_sub.message_id)
    assert anchor_msg is not None
    await broker.cancel_message(anchor_sub.message_id)
    now = anchor_msg.created_at

    ready = await broker.submit(
        queue="jobs",
        payload={"kind": "ready"},
        expires_at=now + timedelta(milliseconds=120),
    )
    delayed = await broker.submit(
        queue="jobs",
        payload={"kind": "delayed"},
        delay=timedelta(milliseconds=40),
        expires_at=now + timedelta(milliseconds=120),
    )

    ready_res = await broker.cancel_message(ready.message_id, reason="drop ready")
    delayed_res = await broker.cancel_message(
        delayed.message_id, reason="drop delayed"
    )

    assert ready_res == CancelResult(
        message_id=ready.message_id,
        cancelled=True,
        status=MessageStatus.CANCELLED,
        reason="drop ready",
    )
    assert delayed_res == CancelResult(
        message_id=delayed.message_id,
        cancelled=True,
        status=MessageStatus.CANCELLED,
        reason="drop delayed",
    )

    stats = await broker.inspect("jobs")
    assert (stats.ready, stats.delayed, stats.leased, stats.expired) == (0, 0, 0, 0)

    summaries = await broker.list_message_summaries(
        "jobs", status=MessageStatus.CANCELLED
    )
    assert {item.message_id for item in summaries.items} == {
        anchor_sub.message_id,
        ready.message_id,
        delayed.message_id,
    }
    assert all(item.last_action == "cancelled" for item in summaries.items)

    # Wait past delay and expires_at, run maintenance, verify neither is claimed or expired.
    await asyncio.sleep(0.16)
    assert await broker.maintain("jobs") == 0
    stats_after = await broker.inspect("jobs")
    assert (stats_after.ready, stats_after.delayed, stats_after.expired) == (0, 0, 0)

    claimed_ids: list[str] = []

    async def handler(message: TaskMessage) -> None:
        claimed_ids.append(message.id)

    worker = broker.worker(
        "jobs",
        handler,
        options=ConsumerOptions(lease_seconds=1, poll_interval=0.005),
    )
    await worker.start()
    await asyncio.sleep(0.05)
    await worker.close()
    assert claimed_ids == []
    assert (await broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_cancel_returns_deterministic_rejection_for_leased_terminal_and_missing(
    broker: Broker,
) -> None:
    # 1. Missing message
    missing_res = await broker.cancel_message("does-not-exist", reason="late")
    assert missing_res == CancelResult(
        message_id="does-not-exist",
        cancelled=False,
        status=None,
        reason=None,
    )

    # 2. LEASED message: must not interfere with extend_lease() or ack()
    leased_sub = await broker.submit(queue="jobs", payload={"kind": "leased"})
    consumer = broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=5, poll_interval=0.001)
    )
    delivery = await consumer.__anext__()
    assert delivery.message.id == leased_sub.message_id
    leased_res = await broker.cancel_message(leased_sub.message_id, reason="too late")
    assert leased_res == CancelResult(
        message_id=leased_sub.message_id,
        cancelled=False,
        status=MessageStatus.LEASED,
        reason=None,
    )
    await delivery.extend_lease(seconds=5)
    assert await delivery.ack() is FinishOutcome.ACKED

    # 3. ACKED message
    acked_res = await broker.cancel_message(leased_sub.message_id, reason="after ack")
    assert acked_res == CancelResult(
        message_id=leased_sub.message_id,
        cancelled=False,
        status=MessageStatus.ACKED,
        reason=None,
    )

    # 4. DEAD_LETTERED message
    dlq_sub = await broker.submit(queue="jobs", payload={"kind": "dlq"})
    dlq_delivery = await consumer.__anext__()
    assert dlq_delivery.message.id == dlq_sub.message_id
    assert await dlq_delivery.reject(reason="bad") is FinishOutcome.DEAD_LETTERED
    dlq_res = await broker.cancel_message(dlq_sub.message_id, reason="after dlq")
    assert dlq_res == CancelResult(
        message_id=dlq_sub.message_id,
        cancelled=False,
        status=MessageStatus.DEAD_LETTERED,
        reason=None,
    )

    # 5. EXPIRED message
    exp_sub = await broker.submit(
        queue="jobs",
        payload={"kind": "exp"},
        expires_at=utc_now() - timedelta(seconds=10),
    )
    exp_res = await broker.cancel_message(exp_sub.message_id, reason="after exp")
    assert exp_res == CancelResult(
        message_id=exp_sub.message_id,
        cancelled=False,
        status=MessageStatus.EXPIRED,
        reason=None,
    )

    # 6. Already CANCELLED message (idempotent non-cancellation)
    ready_sub = await broker.submit(queue="jobs", payload={"kind": "cancel-twice"})
    first_cancel = await broker.cancel_message(ready_sub.message_id, reason="first")
    second_cancel = await broker.cancel_message(ready_sub.message_id, reason="second")
    assert first_cancel == CancelResult(
        message_id=ready_sub.message_id,
        cancelled=True,
        status=MessageStatus.CANCELLED,
        reason="first",
    )
    assert second_cancel == CancelResult(
        message_id=ready_sub.message_id,
        cancelled=False,
        status=MessageStatus.CANCELLED,
        reason=None,
    )

    # Original cancel reason remains intact on the persisted message summary.
    cancelled_page = await broker.list_message_summaries(
        "jobs", status=MessageStatus.CANCELLED
    )
    assert len(cancelled_page.items) == 1
    assert cancelled_page.items[0].last_reason == "first"

    await consumer.close()
    assert (await broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "backend", ("sqlite", pytest.param("redis", marks=pytest.mark.redis))
)
async def test_cancel_emits_cancelled_event_and_metric_only_on_success(
    backend: str, tmp_path: Path
) -> None:
    class _Metrics:
        def __init__(self) -> None:
            self.increments: list[tuple[str, int, dict[str, str]]] = []

        async def increment(self, name: str, value: int = 1, **labels: str) -> None:
            self.increments.append((name, value, labels))

        async def observe(self, name: str, value: float, **labels: str) -> None:
            pass

    class _Sink:
        def __init__(self) -> None:
            self.events: list[TaskqxEvent] = []

        async def emit(self, event: TaskqxEvent) -> None:
            self.events.append(event)

    middleware = Middleware()
    broker_events: list[BrokerEvent] = []
    middleware.add("event", broker_events.append)
    metrics = _Metrics()
    sink = _Sink()

    namespace: str | None = None
    if backend == "sqlite":
        broker: Broker = SQLiteBroker(
            tmp_path / "cancel-obs.db",
            middleware=middleware,
            metrics=metrics,
            event_sink=sink,
        )
    else:
        pytest.importorskip("redis.asyncio")
        namespace = f"taskqx-conformance-cancel-obs-{uuid4()}"
        broker = RedisBroker.from_url(
            namespace=namespace,
            middleware=middleware,
            metrics=metrics,
            event_sink=sink,
        )

    await broker.start()
    try:
        sub = await broker.submit(queue="jobs", payload={"obs": True})
        res1 = await broker.cancel_message(sub.message_id, reason="operator stop")
        assert res1.cancelled is True

        # Second cancel and missing cancel must NOT emit additional events/metrics.
        res2 = await broker.cancel_message(sub.message_id, reason="repeat")
        res3 = await broker.cancel_message("missing-id", reason="missing")
        assert res2.cancelled is False and res3.cancelled is False

        cancelled_metrics = [
            (name, value, labels)
            for name, value, labels in metrics.increments
            if name == "cancelled_total"
        ]
        assert cancelled_metrics == [("cancelled_total", 1, {"queue": "jobs"})]

        cancelled_sink_events = [
            item for item in sink.events if item.event_name == "cancelled"
        ]
        assert len(cancelled_sink_events) == 1
        ev = cancelled_sink_events[0]
        assert ev.message_id == sub.message_id
        assert ev.queue == "jobs"
        assert ev.status == MessageStatus.CANCELLED.value
        assert ev.reason == "operator stop"
        assert ev.backend == backend

        cancelled_broker_events = [
            item for item in broker_events if item.name == "cancelled"
        ]
        assert len(cancelled_broker_events) == 1
        assert cancelled_broker_events[0].reason == "operator stop"
        assert cancelled_broker_events[0].status == "cancelled"
    finally:
        await broker.close()
        if namespace is not None:
            from redis.asyncio import Redis

            cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
            try:
                keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
                if keys:
                    await cleanup.delete(*keys)
            finally:
                await cleanup.aclose()


@pytest.mark.asyncio
async def test_concurrent_cancel_calls_succeed_at_most_once(broker: Broker) -> None:
    sub = await broker.submit(queue="jobs", payload={"race": "double-cancel"})
    results = await asyncio.gather(
        *(
            broker.cancel_message(sub.message_id, reason=f"caller-{i}")
            for i in range(8)
        )
    )
    winners = [res for res in results if res.cancelled]
    losers = [res for res in results if not res.cancelled]
    assert len(winners) == 1
    assert winners[0].status is MessageStatus.CANCELLED
    assert len(losers) == 7
    assert all(res.status is MessageStatus.CANCELLED for res in losers)
    assert (await broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_concurrent_cancel_vs_claim_race_never_corrupts_delivery(
    broker: Broker,
) -> None:
    async def run_round(idx: int) -> None:
        queue = f"race-{idx}"
        target = await broker.submit(queue=queue, payload={"round": idx})
        consumer = broker.consumer(
            queue, options=ConsumerOptions(lease_seconds=5, poll_interval=0.001)
        )
        claimed_ids: list[str] = []

        async def consume_target() -> None:
            async for delivery in consumer:
                claimed_ids.append(delivery.message.id)
                await delivery.ack()
                await consumer.close()

        async def stop_soon() -> None:
            await asyncio.sleep(0.06)
            await consumer.close()

        stopper = asyncio.create_task(stop_soon())
        cancel_res, _ = await asyncio.gather(
            broker.cancel_message(target.message_id, reason="race cancel"),
            consume_target(),
        )
        await stopper

        if cancel_res.cancelled:
            assert cancel_res.status is MessageStatus.CANCELLED
            assert claimed_ids == []
        else:
            assert cancel_res.status in {MessageStatus.LEASED, MessageStatus.ACKED}
            assert claimed_ids == [target.message_id]
        assert (await broker.check_consistency(queue)).consistent

    for idx in range(6):
        await run_round(idx)


@pytest.mark.asyncio
async def test_cancel_after_retry_and_validation_and_closed_broker(
    broker: Broker, tmp_path: Path
) -> None:
    sub = await broker.submit(queue="jobs", payload={"kind": "retried"})
    consumer = broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=5, poll_interval=0.001)
    )
    delivery = await consumer.__anext__()
    assert (
        await delivery.retry(delay=timedelta(seconds=30), reason="backoff")
        is FinishOutcome.RETRIED
    )
    await consumer.close()

    res = await broker.cancel_message(sub.message_id, reason="stop after retry")
    assert res == CancelResult(
        message_id=sub.message_id,
        cancelled=True,
        status=MessageStatus.CANCELLED,
        reason="stop after retry",
    )
    page = await broker.list_message_summaries("jobs", status=MessageStatus.CANCELLED)
    assert len(page.items) == 1
    assert page.items[0].attempt == 1
    assert (await broker.check_consistency("jobs")).consistent

    with pytest.raises(ValidationError):
        await broker.cancel_message(123)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        await broker.cancel_message("id", reason=123)  # type: ignore[arg-type]

    closed_broker = SQLiteBroker(tmp_path / "closed.db")
    await closed_broker.close()
    with pytest.raises(BrokerClosedError):
        await closed_broker.cancel_message("any")
