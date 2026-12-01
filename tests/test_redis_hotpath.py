"""Redis concurrent consumption, group cache, NOGROUP healing, and claim hot-path tests."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    BrokerClosedError,
    ConsumerOptions,
    FinishOutcome,
    HandleContext,
    HandleNext,
    QueueConfig,
    RateLimitConfig,
    RedisBroker,
    SubmitRequest,
    TaskMessage,
    ValidationError,
)


class _CommandCountingProxy:
    """Transparent Redis proxy recording command counts by command name."""

    def __init__(self, client: Any) -> None:
        self._client = client
        self.counts: dict[str, int] = {}

    def reset_counts(self) -> None:
        self.counts.clear()

    @property
    def total_commands(self) -> int:
        return sum(self.counts.values())

    def _record(self, name: str) -> None:
        self.counts[name] = self.counts.get(name, 0) + 1

    async def xgroup_create(self, *args: Any, **kwargs: Any) -> Any:
        self._record("xgroup_create")
        return await self._client.xgroup_create(*args, **kwargs)

    async def xreadgroup(self, *args: Any, **kwargs: Any) -> Any:
        self._record("xreadgroup")
        return await self._client.xreadgroup(*args, **kwargs)

    async def xautoclaim(self, *args: Any, **kwargs: Any) -> Any:
        self._record("xautoclaim")
        return await self._client.xautoclaim(*args, **kwargs)

    async def zrangebyscore(self, *args: Any, **kwargs: Any) -> Any:
        self._record("zrangebyscore")
        return await self._client.zrangebyscore(*args, **kwargs)

    async def sadd(self, *args: Any, **kwargs: Any) -> Any:
        self._record("sadd")
        return await self._client.sadd(*args, **kwargs)

    async def evalsha(self, *args: Any, **kwargs: Any) -> Any:
        self._record("evalsha")
        return await self._client.evalsha(*args, **kwargs)

    async def eval(self, *args: Any, **kwargs: Any) -> Any:
        self._record("eval")
        return await self._client.eval(*args, **kwargs)

    async def script_load(self, *args: Any, **kwargs: Any) -> Any:
        self._record("script_load")
        return await self._client.script_load(*args, **kwargs)

    async def time(self, *args: Any, **kwargs: Any) -> Any:
        self._record("time")
        return await self._client.time(*args, **kwargs)

    async def hgetall(self, *args: Any, **kwargs: Any) -> Any:
        self._record("hgetall")
        return await self._client.hgetall(*args, **kwargs)

    async def hget(self, *args: Any, **kwargs: Any) -> Any:
        self._record("hget")
        return await self._client.hget(*args, **kwargs)

    async def hdel(self, *args: Any, **kwargs: Any) -> Any:
        self._record("hdel")
        return await self._client.hdel(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


@pytest.fixture
async def counted_redis_broker() -> AsyncIterator[
    tuple[RedisBroker, _CommandCountingProxy, str]
]:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-hotpath-{uuid4()}"
    raw = redis_async.Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    proxy = _CommandCountingProxy(raw)
    broker = RedisBroker(proxy, namespace=namespace, pending_recovery_seconds=0.0)
    await broker.start()
    try:
        yield broker, proxy, namespace
    finally:
        await broker.close()
        cleanup = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        try:
            for pattern in (f"{namespace}:*", f"{namespace}-alt:*"):
                keys = [key async for key in cleanup.scan_iter(match=pattern)]
                if keys:
                    await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_broker_caches_consumer_group_per_namespace_and_queue(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
) -> None:
    broker, proxy, namespace = counted_redis_broker
    for idx in range(5):
        await broker.submit(queue="jobs", payload={"idx": idx})

    proxy.reset_counts()
    consumer = broker.consumer("jobs")
    for _ in range(5):
        delivery = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
        assert await delivery.ack() is FinishOutcome.ACKED
    await consumer.close()

    # Group creation and catalog registration happen once per (namespace, queue), not per claim.
    assert proxy.counts.get("xgroup_create", 0) == 1

    # Explicit maintain() and subsequent claims reuse the cached group state.
    await broker.maintain("jobs")
    await broker.submit(queue="jobs", payload={"idx": 5})
    d_next = await asyncio.wait_for(broker.consumer("jobs").__anext__(), timeout=2.0)
    await d_next.ack()
    assert proxy.counts.get("xgroup_create", 0) == 1

    # Deleting the queue invalidates its cached group so reuse recreates it cleanly.
    await broker.admin.delete_queue("jobs")
    await broker.submit(queue="jobs", payload={"idx": 6})
    d_after_del = await asyncio.wait_for(
        broker.consumer("jobs").__anext__(), timeout=2.0
    )
    await d_after_del.ack()
    assert proxy.counts.get("xgroup_create", 0) == 2

    # Switching namespace via select_namespace must not hit the previous namespace's cache.
    broker.select_namespace(f"{namespace}-alt")
    await broker.submit(queue="jobs", payload={"idx": 7})
    d_alt = await asyncio.wait_for(broker.consumer("jobs").__anext__(), timeout=2.0)
    await d_alt.ack()
    assert proxy.counts.get("xgroup_create", 0) == 3


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_broker_heals_nogroup_across_xreadgroup_scripts_and_xautoclaim(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
) -> None:
    broker, proxy, _ = counted_redis_broker
    stream = broker._queue_key("jobs", "stream")

    # Warm the group cache via an initial delivery.
    await broker.submit(queue="jobs", payload={"step": "init"})
    init_delivery = await asyncio.wait_for(
        broker.consumer("jobs").__anext__(), timeout=2.0
    )
    await init_delivery.ack()
    assert proxy.counts.get("xgroup_create", 0) == 1

    # 1. Destroy group before maintain() -> xautoclaim heals NOGROUP and recreates group.
    await broker._redis.xgroup_destroy(stream, broker._group_name())
    await broker.maintain("jobs")
    assert proxy.counts.get("xgroup_create", 0) == 2

    # 2. Destroy group while inline_maintenance=False -> consumer.__anext__() heals NOGROUP in xreadgroup.
    no_inline = RedisBroker(
        proxy, namespace=broker._namespace, inline_maintenance=False
    )
    ready_msg = await no_inline.submit(queue="jobs", payload={"step": "xreadgroup-heal"})
    await broker._redis.xgroup_destroy(stream, broker._group_name())
    recovered_ready = await asyncio.wait_for(
        no_inline.consumer("jobs").__anext__(), timeout=2.0
    )
    assert recovered_ready.message.id == ready_msg.message_id
    assert proxy.counts.get("xgroup_create", 0) == 3

    # 3. Simulated NOGROUP during script execution invalidates cache, rebuilds group, and retries.
    original_evalsha = proxy.evalsha
    inject_nogroup = True

    async def nogroup_once(*args: Any, **kwargs: Any) -> Any:
        nonlocal inject_nogroup
        if inject_nogroup:
            inject_nogroup = False
            raise RuntimeError("NOGROUP No such consumer group 'taskqx'")
        return await original_evalsha(*args, **kwargs)

    proxy.evalsha = nogroup_once  # type: ignore[method-assign]
    try:
        assert await recovered_ready.ack() is FinishOutcome.ACKED
    finally:
        proxy.evalsha = original_evalsha  # type: ignore[method-assign]
    assert proxy.counts.get("xgroup_create", 0) == 4
    assert (await broker.check_consistency("jobs")).consistent


def test_inline_maintenance_and_reader_timeout_validation() -> None:
    class UnusedRedis:
        pass

    with pytest.raises(ValidationError):
        QueueConfig(inline_maintenance="yes")  # type: ignore[arg-type]
    for bad_interval in (-1, -0.1, timedelta(seconds=-1), float("nan"), float("inf"), True):
        with pytest.raises(ValidationError):
            QueueConfig(inline_maintenance_interval=bad_interval)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            RedisBroker(UnusedRedis(), inline_maintenance_interval=bad_interval)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        RedisBroker(UnusedRedis(), inline_maintenance="no")  # type: ignore[arg-type]
    for bad_block in (0, 0.0, -1, timedelta(0), float("nan"), float("inf"), True):
        with pytest.raises(ValidationError):
            RedisBroker(UnusedRedis(), blocking_read_timeout=bad_block)  # type: ignore[arg-type]

    # Zero interval is valid (disables throttling while keeping inline maintenance on).
    assert QueueConfig(inline_maintenance=False, inline_maintenance_interval=0).inline_maintenance is False
    broker = RedisBroker(
        UnusedRedis(),
        inline_maintenance=False,
        inline_maintenance_interval=timedelta(0),
        blocking_read_timeout=timedelta(seconds=2),
    )
    assert broker._default_inline_maintenance is False


@pytest.mark.asyncio
@pytest.mark.redis
async def test_claim_throttles_inline_maintenance_and_supports_scheduler_decoupling(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
) -> None:
    _, proxy, namespace = counted_redis_broker

    # 1. Long interval throttles repeated claims on the same queue to one maintenance pass.
    throttled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=True,
        inline_maintenance_interval=timedelta(seconds=10),
    )
    for idx in range(10):
        await throttled.submit(queue="burst", payload={"idx": idx})
    proxy.reset_counts()
    consumer = throttled.consumer("burst")
    for _ in range(10):
        delivery = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
        assert await delivery.ack() is FinishOutcome.ACKED
    await consumer.close()
    assert proxy.counts.get("xautoclaim", 0) == 1

    # 2. Short interval re-runs inline maintenance after elapsed interval and promotes delayed work.
    short_broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=True,
        inline_maintenance_interval=timedelta(milliseconds=30),
    )
    await short_broker.submit(queue="delayed-q", payload={"kind": "warm"})
    warm = await asyncio.wait_for(
        short_broker.consumer("delayed-q").__anext__(), timeout=2.0
    )
    await warm.ack()
    delayed = await short_broker.submit(
        queue="delayed-q",
        payload={"kind": "delayed"},
        delay=timedelta(milliseconds=25),
    )
    await asyncio.sleep(0.04)
    promoted = await asyncio.wait_for(
        short_broker.consumer(
            "delayed-q", options=ConsumerOptions(poll_interval=0.005)
        ).__anext__(),
        timeout=2.0,
    )
    assert promoted.message.id == delayed.message_id
    await promoted.ack()

    # 3. Decoupled mode (inline_maintenance=False) skips maintenance in claim() and delegates to BackendScheduler,
    #    while per-queue QueueConfig can selectively override both directions.
    decoupled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        queues={
            "inline-on": QueueConfig(
                inline_maintenance=True,
                inline_maintenance_interval=0,
            ),
        },
    )
    for idx in range(3):
        await decoupled.submit(queue="decoupled-q", payload={"idx": idx})
    proxy.reset_counts()
    decoupled_consumer = decoupled.consumer("decoupled-q")
    for _ in range(3):
        item = await asyncio.wait_for(decoupled_consumer.__anext__(), timeout=2.0)
        await item.ack()
    await decoupled_consumer.close()
    assert proxy.counts.get("xautoclaim", 0) == 0
    assert proxy.counts.get("zrangebyscore", 0) == 0

    delayed_decoupled = await decoupled.submit(
        queue="decoupled-q",
        payload={"kind": "scheduler-only"},
        delay=timedelta(milliseconds=10),
    )
    await asyncio.sleep(0.025)
    idle_consumer = decoupled.consumer(
        "decoupled-q", options=ConsumerOptions(poll_interval=0.005)
    )
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(idle_consumer.__anext__(), timeout=0.04)
    await idle_consumer.close()

    # Dedicated BackendScheduler promotes it cleanly.
    scheduler = decoupled.scheduler(queues=["decoupled-q"])
    assert await scheduler.tick() == 1
    from_sched = await asyncio.wait_for(
        decoupled.consumer("decoupled-q").__anext__(), timeout=2.0
    )
    assert from_sched.message.id == delayed_decoupled.message_id
    await from_sched.ack()

    # Per-queue inline_maintenance=True override with interval=0 runs on every claim.
    await decoupled.submit(queue="inline-on", payload={"n": 1})
    await decoupled.submit(queue="inline-on", payload={"n": 2})
    proxy.reset_counts()
    override_consumer = decoupled.consumer("inline-on")
    for _ in range(2):
        item = await asyncio.wait_for(override_consumer.__anext__(), timeout=2.0)
        await item.ack()
    await override_consumer.close()
    assert proxy.counts.get("xautoclaim", 0) == 2

    # Per-queue inline_maintenance=False overrides broker inline_maintenance=True.
    inverted = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=True,
        queues={"quiet": QueueConfig(inline_maintenance=False)},
    )
    await inverted.submit(queue="quiet", payload={"n": 1})
    proxy.reset_counts()
    quiet_delivery = await asyncio.wait_for(
        inverted.consumer("quiet").__anext__(), timeout=2.0
    )
    await quiet_delivery.ack()
    assert proxy.counts.get("xautoclaim", 0) == 0


class _ImmediateEmptyFakeRedis:
    """Minimal fake Redis returning [] immediately on xreadgroup."""

    def __init__(self) -> None:
        self.xreadgroup_calls = 0

    async def ping(self) -> bool:
        return True

    async def setnx(self, _key: str, _value: str) -> int:
        return 1

    async def time(self) -> tuple[int, int]:
        return (1_700_000_000, 0)

    async def xgroup_create(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    async def sadd(self, *_args: Any, **_kwargs: Any) -> int:
        return 1

    async def xreadgroup(self, *_args: Any, **_kwargs: Any) -> list[Any]:
        self.xreadgroup_calls += 1
        return []

    async def aclose(self) -> None:
        return None


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_worker_shared_blocking_reader_eliminates_idle_poll_and_wakes_on_close(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
) -> None:
    _, proxy, namespace = counted_redis_broker

    async def noop(_msg: TaskMessage) -> None:
        pass

    # 1. Decoupled idle queue with concurrency=8: single long-blocking XREADGROUP, instant close().
    decoupled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await decoupled.start()
    proxy.reset_counts()
    worker = decoupled.worker(
        "idle-decoupled",
        noop,
        concurrency=8,
        options=ConsumerOptions(poll_interval=0.002),
    )
    await worker.start()
    await asyncio.sleep(0.20)
    close_started = time.monotonic()
    await asyncio.wait_for(worker.close(), timeout=0.5)
    close_elapsed = time.monotonic() - close_started

    assert close_elapsed < 0.15
    assert proxy.counts.get("xreadgroup", 0) <= 2
    assert proxy.counts.get("xautoclaim", 0) == 0
    assert proxy.counts.get("zrangebyscore", 0) == 0

    # 2. Default inline_maintenance=True on idle queue with concurrency=8: bounded shared reader, not 8 * 100 polls.
    inline_broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
    )
    await inline_broker.start()
    proxy.reset_counts()
    inline_worker = inline_broker.worker(
        "idle-inline",
        noop,
        concurrency=8,
        options=ConsumerOptions(poll_interval=0.002),
    )
    await inline_worker.start()
    await asyncio.sleep(0.20)
    close_started = time.monotonic()
    await asyncio.wait_for(inline_worker.close(), timeout=0.5)
    assert time.monotonic() - close_started < 0.15
    assert proxy.counts.get("xreadgroup", 0) <= 8
    assert proxy.counts.get("xautoclaim", 0) <= 8


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_worker_shared_reader_concurrent_dispatch_short_delay_nogroup_and_disconnect(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, proxy, namespace = counted_redis_broker

    # 1. Concurrent dispatch across 4 slots with distinct consumer_ids and immediate wakeup while blocked.
    decoupled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await decoupled.start()
    active = 0
    max_active = 0
    barrier_ready = asyncio.Event()
    release_barrier = asyncio.Event()
    processed_ids: list[str] = []
    seen_consumers: set[str] = set()
    woke_after_idle = asyncio.Event()

    async def capture_consumer(ctx: HandleContext, call_next: HandleNext) -> None:
        seen_consumers.add(ctx.consumer_id)
        await call_next()

    async def concurrent_handler(msg: TaskMessage) -> None:
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            if msg.payload.get("barrier"):
                if max_active >= 4:
                    barrier_ready.set()
                await release_barrier.wait()
            if msg.payload.get("after_idle"):
                woke_after_idle.set()
            processed_ids.append(msg.id)
        finally:
            active -= 1

    await decoupled.submit_many(
        [SubmitRequest(queue="work", payload={"idx": i, "barrier": True}) for i in range(4)]
        + [SubmitRequest(queue="work", payload={"idx": i}) for i in range(4, 24)]
    )
    proxy.reset_counts()
    worker = decoupled.worker(
        "work",
        concurrent_handler,
        concurrency=4,
        consumer_id="slot",
        around_handle=[capture_consumer],
    )
    await worker.start()
    try:
        await asyncio.wait_for(barrier_ready.wait(), timeout=2.0)
        assert max_active == 4
        release_barrier.set()

        async def _wait_count(expected: int) -> None:
            while len(processed_ids) < expected:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(_wait_count(24), timeout=3.0)
        # Let shared reader enter long 5s XREADGROUP BLOCK, then verify instant wakeup on new submit.
        await asyncio.sleep(0.05)
        t0 = time.monotonic()
        await decoupled.submit(queue="work", payload={"after_idle": True})
        await asyncio.wait_for(woke_after_idle.wait(), timeout=1.0)
        assert time.monotonic() - t0 < 0.5
        assert seen_consumers == {"slot-1", "slot-2", "slot-3", "slot-4"}
        assert proxy.counts.get("xreadgroup", 0) < 25
    finally:
        release_barrier.set()
        await asyncio.wait_for(worker.close(), timeout=2.0)

    # 2. Default inline_maintenance=True promotes short 30ms delay while worker is blocked idle,
    #    and heals NOGROUP if the consumer group is destroyed mid-run.
    inline_broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
    )
    await inline_broker.start()
    delayed_done = asyncio.Event()
    healed_done = asyncio.Event()

    async def delay_handler(msg: TaskMessage) -> None:
        if msg.payload.get("kind") == "delayed":
            delayed_done.set()
        if msg.payload.get("kind") == "healed":
            healed_done.set()

    delay_worker = inline_broker.worker("delay-work", delay_handler, concurrency=3)
    await delay_worker.start()
    try:
        await asyncio.sleep(0.02)
        await inline_broker.submit(
            queue="delay-work",
            payload={"kind": "delayed"},
            delay=timedelta(milliseconds=30),
        )
        await asyncio.wait_for(delayed_done.wait(), timeout=2.0)

        await inline_broker._redis.xgroup_destroy(
            inline_broker._queue_key("delay-work", "stream"),
            inline_broker._group_name(),
        )
        await inline_broker.submit(queue="delay-work", payload={"kind": "healed"})
        await asyncio.wait_for(healed_done.wait(), timeout=2.0)
    finally:
        await asyncio.wait_for(delay_worker.close(), timeout=2.0)

    # 3. Transient xreadgroup disconnect inside shared reader triggers worker backoff & recovery.
    original_xreadgroup = proxy.xreadgroup
    failures_remaining = 2

    async def flaky_xreadgroup(*args: Any, **kwargs: Any) -> Any:
        nonlocal failures_remaining
        if failures_remaining > 0:
            failures_remaining -= 1
            raise ConnectionError("transient shared reader blip")
        return await original_xreadgroup(*args, **kwargs)

    proxy.xreadgroup = flaky_xreadgroup  # type: ignore[method-assign]
    recovered = asyncio.Event()

    async def recover_handler(_msg: TaskMessage) -> None:
        recovered.set()

    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    resilient = RedisBroker(
        proxy,
        namespace=namespace,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await resilient.submit(queue="flaky-work", payload={"ok": True})
    resilient_worker = resilient.worker("flaky-work", recover_handler, concurrency=3)
    try:
        await resilient_worker.start()
        await asyncio.wait_for(recovered.wait(), timeout=3.0)
    finally:
        proxy.xreadgroup = original_xreadgroup  # type: ignore[method-assign]
        await asyncio.wait_for(resilient_worker.close(), timeout=2.0)
    assert any(
        r.name == "taskqx.worker"
        and r.levelno == logging.WARNING
        and r.__dict__.get("action") == "claim"
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_redis_worker_does_not_busy_spin_on_immediate_empty_fake_xreadgroup() -> None:
    fake = _ImmediateEmptyFakeRedis()
    broker = RedisBroker(
        fake,
        namespace=f"fake-{uuid4()}",
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )

    async def noop(_msg: TaskMessage) -> None:
        pass

    worker = broker.worker(
        "jobs",
        noop,
        concurrency=4,
        options=ConsumerOptions(poll_interval=0.03),
    )
    await worker.start()
    await asyncio.sleep(0.15)
    await asyncio.wait_for(worker.close(), timeout=0.5)
    assert fake.xreadgroup_calls <= 12


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_hotpath_command_roundtrips_and_broker_close_wakeup(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
) -> None:
    _, proxy, namespace = counted_redis_broker

    # 1. Claim/ACK command roundtrips: unthrottled standalone vs throttled & decoupled shared TaskWorker.
    count = 50
    unthrottled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=True,
        inline_maintenance_interval=0,
    )
    await unthrottled.start()
    await unthrottled.submit_many(
        [SubmitRequest(queue="unthrottled", payload={"i": i}) for i in range(count)]
    )
    proxy.reset_counts()
    seq_consumer = unthrottled.consumer("unthrottled")
    for _ in range(count):
        delivery = await asyncio.wait_for(seq_consumer.__anext__(), timeout=2.0)
        assert await delivery.ack() is FinishOutcome.ACKED
    await seq_consumer.close()
    unthrottled_cmds = proxy.total_commands

    decoupled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await decoupled.start()
    await decoupled.submit_many(
        [SubmitRequest(queue="decoupled", payload={"i": i}) for i in range(count)]
    )
    processed = 0
    done = asyncio.Event()

    async def count_handler(_msg: TaskMessage) -> None:
        nonlocal processed
        processed += 1
        if processed == count:
            done.set()

    proxy.reset_counts()
    worker = decoupled.worker("decoupled", count_handler, concurrency=8)
    await worker.start()
    try:
        await asyncio.wait_for(done.wait(), timeout=3.0)
    finally:
        await asyncio.wait_for(worker.close(), timeout=1.0)
    decoupled_cmds = proxy.total_commands

    assert proxy.counts.get("xgroup_create", 0) == 1
    assert proxy.counts.get("xautoclaim", 0) == 0
    assert proxy.counts.get("zrangebyscore", 0) == 0
    assert proxy.counts.get("xreadgroup", 0) < count
    # Claim (TIME + EVALSHA + HGETALL + batched XREADGROUP) + ACK (TIME + EVALSHA) <= 7 cmds/msg.
    assert decoupled_cmds <= count * 7
    assert decoupled_cmds * 1.5 < unthrottled_cmds

    # 2. Idle queue command reduction on TaskWorker vs unthrottled blind polling.
    async def noop(_msg: TaskMessage) -> None:
        pass

    proxy.reset_counts()
    idle_decoupled = decoupled.worker(
        "idle-check",
        noop,
        concurrency=8,
        options=ConsumerOptions(poll_interval=0.002),
    )
    await idle_decoupled.start()
    await asyncio.sleep(0.15)
    await asyncio.wait_for(idle_decoupled.close(), timeout=0.5)
    assert proxy.total_commands <= 6

    inline_default = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
    )
    await inline_default.start()
    proxy.reset_counts()
    idle_inline = inline_default.worker(
        "idle-inline-check",
        noop,
        concurrency=8,
        options=ConsumerOptions(poll_interval=0.002),
    )
    await idle_inline.start()
    await asyncio.sleep(0.15)
    await asyncio.wait_for(idle_inline.close(), timeout=0.5)
    assert proxy.total_commands <= 40

    # 3. Calling broker.close() while TaskWorker is blocked in long XREADGROUP exits immediately with BrokerClosedError.
    close_ns = f"{namespace}-close"
    closing_broker = RedisBroker.from_url(
        namespace=close_ns,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await closing_broker.start()
    try:
        closing_worker = closing_broker.worker("close-q", noop, concurrency=4)
        runner = asyncio.create_task(closing_worker.run())
        await asyncio.sleep(0.03)
        await asyncio.wait_for(closing_broker.close(), timeout=0.5)
        with pytest.raises(BrokerClosedError):
            await asyncio.wait_for(runner, timeout=0.5)
    finally:
        from redis.asyncio import Redis

        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{close_ns}:*")]
            if keys:
                await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()
        await closing_broker.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_cluster_mode_concurrent_worker_uses_shared_reader_and_group_cache() -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-hotpath-cluster-{uuid4()}"
    raw = redis_async.Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    proxy = _CommandCountingProxy(raw)
    broker = RedisBroker(
        proxy,
        namespace=namespace,
        cluster_mode=True,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await broker.start()
    try:
        await broker.submit_many(
            [SubmitRequest(queue="cjobs", payload={"idx": i}) for i in range(12)]
        )
        done = asyncio.Event()
        seen: list[int] = []

        async def handler(msg: TaskMessage) -> None:
            seen.append(int(msg.payload["idx"]))
            if len(seen) == 12:
                done.set()

        proxy.reset_counts()
        worker = broker.worker("cjobs", handler, concurrency=4)
        await worker.start()
        try:
            await asyncio.wait_for(done.wait(), timeout=2.0)
        finally:
            await asyncio.wait_for(worker.close(), timeout=1.0)
        assert sorted(seen) == list(range(12))
        assert proxy.counts.get("xgroup_create", 0) == 1
        assert proxy.counts.get("xreadgroup", 0) < 12
        assert (await broker.check_consistency("cjobs")).consistent
    finally:
        await broker.close()
        cleanup = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        try:
            for pattern in (f"{namespace}:*", f"{{{namespace}:queue:*}}:*"):
                keys = [key async for key in cleanup.scan_iter(match=pattern)]
                if keys:
                    await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_shared_reader_respects_paused_queue_before_and_during_blocking_read() -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-hotpath-paused-{uuid4()}"
    raw = redis_async.Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    proxy = _CommandCountingProxy(raw)
    broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await broker.start()
    try:
        # Case 1: Queue paused before TaskWorker starts must neither dispatch nor spin XREADGROUP.
        await broker.pause_queue("paused-q")
        await broker.submit_many(
            [SubmitRequest(queue="paused-q", payload={"idx": 0}), SubmitRequest(queue="paused-q", payload={"idx": 1})]
        )

        seen: list[int] = []
        batch1_done = asyncio.Event()
        batch2_done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            idx = int(msg.payload["idx"])
            seen.append(idx)
            if sorted(seen[:2]) == [0, 1] and len(seen) >= 2:
                batch1_done.set()
            if idx == 2:
                batch2_done.set()

        proxy.reset_counts()
        worker = broker.worker(
            "paused-q",
            handler,
            concurrency=4,
            options=ConsumerOptions(poll_interval=0.02),
        )
        await worker.start()
        try:
            await asyncio.sleep(0.08)
            assert seen == []
            assert proxy.counts.get("xreadgroup", 0) == 0
            assert 1 <= proxy.counts.get("hget", 0) <= 8

            # Resuming drains buffered entries promptly.
            await broker.resume_queue("paused-q")
            await asyncio.wait_for(batch1_done.wait(), timeout=2.0)
            assert sorted(seen) == [0, 1]

            # Case 2: Pause while shared reader is idle/blocked in XREADGROUP BLOCK 5000,
            # then submit idx=2 so XREADGROUP wakes up mid-block; CLAIM must return -2,
            # preserve the message, and enter paused wait without spinning.
            await asyncio.sleep(0.03)
            await broker.pause_queue("paused-q")
            await broker.submit(queue="paused-q", payload={"idx": 2})
            await asyncio.sleep(0.06)
            assert len(seen) == 2 and 2 not in seen

            proxy.reset_counts()
            await asyncio.sleep(0.08)
            assert proxy.counts.get("xreadgroup", 0) == 0
            assert 1 <= proxy.counts.get("hget", 0) <= 8

            await broker.resume_queue("paused-q")
            await asyncio.wait_for(batch2_done.wait(), timeout=2.0)
            assert sorted(seen) == [0, 1, 2]
        finally:
            await asyncio.wait_for(worker.close(), timeout=1.0)
        assert (await broker.check_consistency("paused-q")).consistent
    finally:
        await broker.close()
        cleanup = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
            if keys:
                await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_worker_shared_reader_rate_limit_and_max_concurrency_no_busy_spin(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
) -> None:
    _, proxy, namespace = counted_redis_broker
    rl_broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        queues={
            "rl-q": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=1.0, burst=1)),
            "mc-q": QueueConfig(max_concurrency=1),
        },
    )
    await rl_broker.start()
    try:
        # 1. Rate-limited items defer cleanly to delayed and reader blocks instead of spinning.
        for idx in range(5):
            await rl_broker.submit(queue="rl-q", payload={"idx": idx})
        first_done = asyncio.Event()
        rl_seen: list[int] = []

        async def rl_handler(msg: TaskMessage) -> None:
            rl_seen.append(int(msg.payload["idx"]))
            first_done.set()

        rl_worker = rl_broker.worker(
            "rl-q",
            rl_handler,
            concurrency=4,
            options=ConsumerOptions(poll_interval=0.02),
        )
        await rl_worker.start()
        try:
            await asyncio.wait_for(first_done.wait(), timeout=2.0)
            await asyncio.sleep(0.05)
            proxy.reset_counts()
            await asyncio.sleep(0.15)
            assert proxy.counts.get("xreadgroup", 0) <= 6
            assert (await rl_broker.observe_queue("rl-q")).delayed == 4
            pending = await rl_broker._redis.xpending(
                rl_broker._queue_key("rl-q", "stream"), rl_broker._group_name()
            )
            assert int(pending["pending"]) == 0
        finally:
            await asyncio.wait_for(rl_worker.close(), timeout=1.0)

        # 2. max_concurrency throttles excess worker slots with bounded polling and completes all tasks.
        for idx in range(6):
            await rl_broker.submit(queue="mc-q", payload={"idx": idx})
        gate_entered = asyncio.Event()
        release_gate = asyncio.Event()
        all_done = asyncio.Event()
        mc_seen: list[int] = []

        async def mc_handler(msg: TaskMessage) -> None:
            idx = int(msg.payload["idx"])
            if idx == 0 and not release_gate.is_set():
                gate_entered.set()
                await release_gate.wait()
            mc_seen.append(idx)
            if len(mc_seen) == 6:
                all_done.set()

        mc_worker = rl_broker.worker(
            "mc-q",
            mc_handler,
            concurrency=4,
            options=ConsumerOptions(poll_interval=0.02),
        )
        await mc_worker.start()
        try:
            await asyncio.wait_for(gate_entered.wait(), timeout=2.0)
            await asyncio.sleep(0.03)
            proxy.reset_counts()
            await asyncio.sleep(0.12)
            assert proxy.counts.get("xreadgroup", 0) <= 10
            assert len(mc_seen) == 0
            release_gate.set()
            await asyncio.wait_for(all_done.wait(), timeout=2.0)
        finally:
            release_gate.set()
            await asyncio.wait_for(mc_worker.close(), timeout=1.0)
        stats = await rl_broker.inspect("mc-q")
        assert (stats.acked_total, stats.dead_letters, stats.delayed, stats.ready) == (
            6,
            0,
            0,
            0,
        )
        assert (await rl_broker.check_consistency("mc-q")).consistent
    finally:
        await rl_broker.close()


@pytest.mark.asyncio
async def test_redis_multi_queue_worker_does_not_busy_spin_on_immediate_empty_fake_xreadgroup() -> None:
    fake = _ImmediateEmptyFakeRedis()
    broker = RedisBroker(
        fake,
        namespace=f"fake-mq-{uuid4()}",
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )

    async def noop(_msg: TaskMessage) -> None:
        pass

    worker = broker.worker(
        ["q1", "q2"],
        noop,
        concurrency=4,
        options=ConsumerOptions(poll_interval=0.03),
    )
    await worker.start()
    await asyncio.sleep(0.15)
    await asyncio.wait_for(worker.close(), timeout=0.5)
    assert fake.xreadgroup_calls <= 24


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_multi_queue_worker_shares_readers_wakes_on_submit_and_closes_fast(
    counted_redis_broker: tuple[RedisBroker, _CommandCountingProxy, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, proxy, namespace = counted_redis_broker
    decoupled = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await decoupled.start()

    woke = asyncio.Event()
    handled: list[tuple[str, int]] = []

    async def handler(msg: TaskMessage) -> None:
        handled.append((msg.queue, int(msg.payload["idx"])))
        if msg.queue == "q3" and msg.payload.get("wake"):
            woke.set()

    proxy.reset_counts()
    worker = decoupled.worker(
        ["q1", "q2", "q3"],
        handler,
        concurrency=4,
        options=ConsumerOptions(poll_interval=0.002),
    )
    await worker.start()
    try:
        # 1. Idle across 3 queues: shared blocking readers avoid blind polling.
        await asyncio.sleep(0.15)
        assert proxy.counts.get("xreadgroup", 0) <= 6

        # 2. Submit to lowest-priority queue while idle wakes immediately (< 0.5s).
        t0 = time.monotonic()
        await decoupled.submit(queue="q3", payload={"idx": 1, "wake": True})
        await asyncio.wait_for(woke.wait(), timeout=1.0)
        assert time.monotonic() - t0 < 0.5
        assert handled == [("q3", 1)]

        # 3. Close while all 3 readers are blocked in long XREADGROUP finishes immediately.
        await asyncio.sleep(0.03)
        close_t0 = time.monotonic()
        await asyncio.wait_for(worker.close(), timeout=0.5)
        assert time.monotonic() - close_t0 < 0.15
    finally:
        await asyncio.wait_for(worker.close(), timeout=0.5)

    # 4. Per-queue xreadgroup disconnect isolates faulty queue while healthy queue continues.
    original_xreadgroup = proxy.xreadgroup
    q1_stream = decoupled._queue_key("flaky-q1", "stream")
    failures_remaining = 2

    async def flaky_q1_xreadgroup(
        groupname: str,
        consumername: str,
        streams: dict[Any, Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        nonlocal failures_remaining
        if q1_stream in streams and failures_remaining > 0:
            failures_remaining -= 1
            raise ConnectionError("transient flaky-q1 stream blip")
        return await original_xreadgroup(
            groupname, consumername, streams, *args, **kwargs
        )

    proxy.xreadgroup = flaky_q1_xreadgroup  # type: ignore[method-assign]
    q2_done = asyncio.Event()
    all_done = asyncio.Event()
    seen_queues: list[str] = []

    async def disconnect_handler(msg: TaskMessage) -> None:
        seen_queues.append(msg.queue)
        if msg.queue == "healthy-q2":
            q2_done.set()
        if len(seen_queues) == 2:
            all_done.set()

    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    resilient_worker = decoupled.worker(
        ["flaky-q1", "healthy-q2"],
        disconnect_handler,
        concurrency=2,
        options=ConsumerOptions(poll_interval=0.002),
    )
    await decoupled.submit(queue="flaky-q1", payload={"ok": 1})
    await decoupled.submit(queue="healthy-q2", payload={"ok": 2})
    try:
        await resilient_worker.start()
        await asyncio.wait_for(q2_done.wait(), timeout=0.5)
        await asyncio.wait_for(all_done.wait(), timeout=2.0)
    finally:
        proxy.xreadgroup = original_xreadgroup  # type: ignore[method-assign]
        await asyncio.wait_for(resilient_worker.close(), timeout=1.0)

    assert set(seen_queues) == {"flaky-q1", "healthy-q2"}
    assert any(
        r.name == "taskqx.worker"
        and r.levelno == logging.WARNING
        and r.__dict__.get("action") == "claim"
        and r.__dict__.get("queue") == "flaky-q1"
        for r in caplog.records
    )

    # 5. Calling broker.close() while multi-queue worker is blocked exits with BrokerClosedError.
    close_ns = f"{namespace}-mq-close"
    closing_broker = RedisBroker.from_url(
        namespace=close_ns,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await closing_broker.start()

    async def noop(_msg: TaskMessage) -> None:
        pass

    try:
        closing_worker = closing_broker.worker(["cq1", "cq2"], noop, concurrency=2)
        runner = asyncio.create_task(closing_worker.run())
        await asyncio.sleep(0.03)
        await asyncio.wait_for(closing_broker.close(), timeout=0.5)
        with pytest.raises(BrokerClosedError):
            await asyncio.wait_for(runner, timeout=0.5)
    finally:
        from redis.asyncio import Redis

        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{close_ns}:*")]
            if keys:
                await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()
        await closing_broker.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_claim_skips_cancelled_stream_entry_without_returning_none() -> None:
    from redis.asyncio import Redis

    namespace = f"taskqx-skip-stale-{uuid4()}"
    client = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    broker = RedisBroker(client, namespace=namespace, pending_recovery_seconds=0.0)
    await broker.start()
    try:
        first = await broker.submit(queue="jobs", payload={"seq": 1})
        second = await broker.submit(queue="jobs", payload={"seq": 2})
        cancelled = await broker.cancel_message(first.message_id)
        assert cancelled.cancelled is True

        # Leave a stale stream entry for the cancelled message ahead of seq=2.
        await client.xadd(
            broker._queue_key("jobs", "stream"),
            {"message_id": first.message_id},
        )
        delivery = await broker._claim("jobs", "c-skip", 5.0)
        assert delivery is not None
        assert delivery.message.id == second.message_id
        assert await delivery.ack() is FinishOutcome.ACKED
    finally:
        await broker.close()
        keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
        if keys:
            await client.unlink(*keys)
        await client.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_multi_queue_worker_paused_buffered_queue_does_not_busy_spin() -> None:
    from redis.asyncio import Redis

    namespace = f"taskqx-mq-paused-nospin-{uuid4()}"
    raw = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    proxy = _CommandCountingProxy(raw)
    broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=False,
        blocking_read_timeout=timedelta(seconds=2),
    )
    await broker.start()
    try:
        # Buffer entries in q_paused, pause it, and verify sibling q_active still runs without spinning.
        await broker.submit(queue="q_paused", payload={"n": 1})
        await broker.submit(queue="q_paused", payload={"n": 2})
        await broker.pause_queue("q_paused")

        active_done = asyncio.Event()
        seen: list[str] = []

        async def handler(msg: TaskMessage) -> None:
            seen.append(msg.queue)
            if msg.queue == "q_active":
                active_done.set()

        worker = broker.worker(
            ["q_paused", "q_active"],
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.05),
        )
        await worker.start()
        try:
            await asyncio.sleep(0.05)
            before_idle = proxy.total_commands
            await asyncio.sleep(0.15)
            idle_cmds = proxy.total_commands - before_idle
            # With poll_interval=0.05 over 0.15s, should be a handful of checks, never hundreds/thousands.
            assert idle_cmds < 40, f"suspected busy-spin: {idle_cmds} commands in 150ms"

            await broker.submit(queue="q_active", payload={"ok": True})
            await asyncio.wait_for(active_done.wait(), timeout=1.0)
            assert seen == ["q_active"]
        finally:
            await worker.close()
    finally:
        await broker.close()
        keys = [key async for key in raw.scan_iter(match=f"{namespace}:*")]
        if keys:
            await raw.unlink(*keys)
        await raw.aclose()
