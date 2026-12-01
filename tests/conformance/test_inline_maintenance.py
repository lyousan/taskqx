"""Cross-backend contract tests for inline_maintenance and throttling."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    ConsumerOptions,
    FinishOutcome,
    QueueConfig,
    RedisBroker,
    SQLiteBroker,
    TaskConsumer,
    TaskDelivery,
    ValidationError,
)
from taskqx.types import utc_now
from tests.support import CrossSlotEnforcingProxy, cleanup_redis_namespaces

Broker = SQLiteBroker | RedisBroker


async def _next_delivery(consumer: TaskConsumer, *, timeout: float = 2.0) -> TaskDelivery:
    return await asyncio.wait_for(consumer.__anext__(), timeout=timeout)


@pytest.fixture(
    params=(
        "sqlite",
        pytest.param("redis", marks=pytest.mark.redis),
        pytest.param("redis-cluster", marks=pytest.mark.redis),
    )
)
async def make_broker(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[Callable[..., Broker]]:
    backend = str(request.param)
    created: list[Broker] = []
    clients: list[Any] = []
    namespaces: list[str] = []
    db_counter = 0

    def _factory(**kwargs: Any) -> Broker:
        nonlocal db_counter
        db_override = kwargs.pop("database", None)
        ns_override = kwargs.pop("namespace", None)
        if backend == "sqlite":
            db_counter += 1
            db_path = (
                db_override
                if db_override is not None
                else tmp_path / f"inline-maint-{db_counter}.db"
            )
            instance: Broker = SQLiteBroker(db_path, **kwargs)
            created.append(instance)
            return instance
        redis_async = pytest.importorskip("redis.asyncio")
        namespace = str(
            ns_override if ns_override is not None else f"taskqx-inline-{uuid4()}"
        )
        if namespace not in namespaces:
            namespaces.append(namespace)
        raw_client = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        clients.append(raw_client)
        client: Any = raw_client
        if backend == "redis-cluster":
            client = CrossSlotEnforcingProxy(raw_client)
            kwargs.setdefault("cluster_mode", True)
        instance = RedisBroker(client, namespace=namespace, **kwargs)
        created.append(instance)
        return instance

    try:
        yield _factory
    finally:
        for instance in created:
            await instance.close()
        for raw_client in clients:
            await raw_client.aclose()
        await cleanup_redis_namespaces(namespaces)


def test_sqlite_inline_maintenance_validation_and_defaults() -> None:
    with pytest.raises(ValidationError):
        SQLiteBroker(inline_maintenance="no")  # type: ignore[arg-type]
    for bad_interval in (
        -1,
        -0.1,
        timedelta(seconds=-1),
        float("nan"),
        float("inf"),
        True,
    ):
        with pytest.raises(ValidationError):
            SQLiteBroker(inline_maintenance_interval=bad_interval)  # type: ignore[arg-type]

    assert SQLiteBroker() is not None
    assert SQLiteBroker(
        inline_maintenance=False,
        inline_maintenance_interval=timedelta(0),
    ) is not None


@pytest.mark.asyncio
async def test_inline_maintenance_disable_throttle_and_queue_overrides(
    make_broker: Callable[..., Broker],
) -> None:
    # 1. inline_maintenance=False skips claim-time maintenance; QueueConfig overrides per queue.
    decoupled = make_broker(
        inline_maintenance=False,
        queues={
            "inline-on": QueueConfig(
                inline_maintenance=True,
                inline_maintenance_interval=0,
            ),
        },
    )
    async with decoupled:
        delayed = await decoupled.submit(
            queue="decoupled-q",
            payload={"kind": "scheduler-only"},
            delay=timedelta(milliseconds=15),
        )
        await asyncio.sleep(0.03)
        consumer = decoupled.consumer(
            "decoupled-q", options=ConsumerOptions(poll_interval=0.005)
        )
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(consumer.__anext__(), timeout=0.04)
        await consumer.close()

        # Dedicated BackendScheduler promotes delayed message cleanly.
        assert await decoupled.scheduler(queues=["decoupled-q"]).tick() == 1
        delivered = await _next_delivery(decoupled.consumer("decoupled-q"))
        assert delivered.message.id == delayed.message_id
        assert await delivered.ack() is FinishOutcome.ACKED

        # Per-queue QueueConfig(inline_maintenance=True) enables inline maintenance.
        inline_delayed = await decoupled.submit(
            queue="inline-on",
            payload={"kind": "inline-override"},
            delay=timedelta(milliseconds=15),
        )
        await asyncio.sleep(0.03)
        delivered_override = await _next_delivery(
            decoupled.consumer(
                "inline-on", options=ConsumerOptions(poll_interval=0.005)
            )
        )
        assert delivered_override.message.id == inline_delayed.message_id
        assert await delivered_override.ack() is FinishOutcome.ACKED

    # 2. Long inline_maintenance_interval throttles per-queue independently.
    throttled = make_broker(
        inline_maintenance=True,
        inline_maintenance_interval=timedelta(seconds=10),
        queues={"quiet": QueueConfig(inline_maintenance=False)},
    )
    async with throttled:
        # First claim on q1 runs inline maintenance and records throttle timestamp.
        await throttled.submit(queue="q1", payload={"step": "warm"})
        warm_q1 = await _next_delivery(throttled.consumer("q1"))
        assert await warm_q1.ack() is FinishOutcome.ACKED

        # Delayed message on q1 becomes due while within 10s throttle window -> claim skips maintenance.
        delayed_q1 = await throttled.submit(
            queue="q1",
            payload={"step": "throttled"},
            delay=timedelta(milliseconds=15),
        )
        # Meanwhile q2 has its own independent throttle window and runs on first claim.
        delayed_q2 = await throttled.submit(
            queue="q2",
            payload={"step": "independent"},
            delay=timedelta(milliseconds=15),
        )
        await asyncio.sleep(0.03)

        q1_consumer = throttled.consumer("q1", options=ConsumerOptions(poll_interval=0.005))
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(q1_consumer.__anext__(), timeout=0.04)
        await q1_consumer.close()

        q2_delivery = await _next_delivery(
            throttled.consumer("q2", options=ConsumerOptions(poll_interval=0.005))
        )
        assert q2_delivery.message.id == delayed_q2.message_id
        assert await q2_delivery.ack() is FinishOutcome.ACKED

        # Explicit maintain() advances q1 regardless of throttle.
        assert await throttled.maintain("q1") >= 1
        q1_delivery = await _next_delivery(throttled.consumer("q1"))
        assert q1_delivery.message.id == delayed_q1.message_id
        assert await q1_delivery.ack() is FinishOutcome.ACKED

        # Per-queue inline_maintenance=False overrides broker inline_maintenance=True.
        await throttled.submit(
            queue="quiet",
            payload={"step": "quiet"},
            delay=timedelta(milliseconds=15),
        )
        await asyncio.sleep(0.03)
        quiet_consumer = throttled.consumer(
            "quiet", options=ConsumerOptions(poll_interval=0.005)
        )
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(quiet_consumer.__anext__(), timeout=0.04)
        await quiet_consumer.close()

    # 3. Short inline_maintenance_interval re-enables inline maintenance once elapsed.
    short_throttled = make_broker(
        inline_maintenance=True,
        inline_maintenance_interval=timedelta(milliseconds=30),
    )
    async with short_throttled:
        await short_throttled.submit(queue="short-q", payload={"step": "warm"})
        warm_short = await _next_delivery(short_throttled.consumer("short-q"))
        assert await warm_short.ack() is FinishOutcome.ACKED

        due_short = await short_throttled.submit(
            queue="short-q",
            payload={"step": "after-interval"},
            delay=timedelta(milliseconds=15),
        )
        await asyncio.sleep(0.045)
        delivered_short = await _next_delivery(
            short_throttled.consumer(
                "short-q", options=ConsumerOptions(poll_interval=0.005)
            )
        )
        assert delivered_short.message.id == due_short.message_id
        assert await delivered_short.ack() is FinishOutcome.ACKED


@pytest.mark.asyncio
async def test_sqlite_default_inline_maintenance_preserves_zero_interval_compatibility(
    tmp_path: Path,
) -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        tmp_path / "sqlite-compat.db",
        clock=lambda: now[0],
    ) as broker:
        await broker.submit(queue="jobs", payload={"n": 1})
        first = await broker.consumer("jobs").__anext__()
        assert await first.ack() is FinishOutcome.ACKED

        delayed = await broker.submit(
            queue="jobs",
            payload={"n": 2},
            delay=timedelta(seconds=5),
        )
        now[0] += timedelta(seconds=6)
        second = await asyncio.wait_for(
            broker.consumer("jobs", options=ConsumerOptions(poll_interval=0.002)).__anext__(),
            timeout=1.0,
        )
        assert second.message.id == delayed.message_id
        assert await second.ack() is FinishOutcome.ACKED
