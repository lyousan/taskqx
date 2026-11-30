"""Cross-backend contract tests for distributed rate limiting and max_concurrency."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    BrokerEvent,
    ConsumerOptions,
    FinishOutcome,
    MessageStatus,
    Middleware,
    QueueConfig,
    RateLimitConfig,
    RedisBroker,
    SQLiteBroker,
    SubmitRequest,
    TaskDelivery,
    TaskMessage,
    TaskqxEvent,
    ValidationError,
)
from taskqx.broker.redis_calls import redis_cluster_slot
from taskqx.submission.base import PreparedSubmission
from taskqx.types import utc_now

Broker = SQLiteBroker | RedisBroker


async def _next_delivery(consumer: Any, *, timeout: float = 2.0) -> TaskDelivery:
    delivery: TaskDelivery = await asyncio.wait_for(consumer.__anext__(), timeout=timeout)
    return delivery


class _CrossSlotEnforcingProxy:
    """Proxy enforcing Redis Cluster single-slot rules on multi-key commands."""

    def __init__(self, client: Any) -> None:
        self._client = client

    @staticmethod
    def _assert_single_slot(command: str, keys: tuple[Any, ...]) -> None:
        if len(keys) <= 1:
            return
        slots = {redis_cluster_slot(str(key)) for key in keys}
        if len(slots) > 1:
            from redis.exceptions import ResponseError

            raise ResponseError(
                f"CROSSSLOT Keys in request don't hash to the same slot ({command}): {keys!r}"
            )

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        self._assert_single_slot("EVAL", keys_and_args[:numkeys])
        return await self._client.eval(script, numkeys, *keys_and_args)

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        self._assert_single_slot("EVALSHA", keys_and_args[:numkeys])
        return await self._client.evalsha(sha, numkeys, *keys_and_args)

    async def mget(self, keys: Any, *args: Any) -> Any:
        all_keys = tuple(keys) + tuple(args)
        self._assert_single_slot("MGET", all_keys)
        return await self._client.mget(keys, *args)

    async def exists(self, *keys: Any) -> Any:
        self._assert_single_slot("EXISTS", keys)
        return await self._client.exists(*keys)

    async def unlink(self, *keys: Any) -> Any:
        self._assert_single_slot("UNLINK", keys)
        return await self._client.unlink(*keys)

    async def delete(self, *keys: Any) -> Any:
        self._assert_single_slot("DEL", keys)
        return await self._client.delete(*keys)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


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
                else tmp_path / f"rate-limit-{db_counter}.db"
            )
            instance: Broker = SQLiteBroker(db_path, **kwargs)
            created.append(instance)
            return instance
        redis_async = pytest.importorskip("redis.asyncio")
        namespace = str(
            ns_override if ns_override is not None else f"taskqx-rl-{uuid4()}"
        )
        if namespace not in namespaces:
            namespaces.append(namespace)
        raw_client = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        clients.append(raw_client)
        client: Any = raw_client
        if backend == "redis-cluster":
            client = _CrossSlotEnforcingProxy(raw_client)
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
        if namespaces:
            redis_async = pytest.importorskip("redis.asyncio")
            cleanup = redis_async.Redis.from_url(
                "redis://127.0.0.1:6379/2", decode_responses=True
            )
            try:
                for ns in namespaces:
                    for pattern in (f"{ns}:*", f"{{{ns}:queue:*}}:*"):
                        keys = [key async for key in cleanup.scan_iter(match=pattern)]
                        if keys:
                            await cleanup.unlink(*keys)
            finally:
                await cleanup.aclose()


@pytest.mark.asyncio
async def test_rate_limit_config_validation_and_message_key_propagation(
    make_broker: Callable[..., Broker],
) -> None:
    cfg = RateLimitConfig(rate_per_second=10, burst=2)
    assert isinstance(cfg.rate_per_second, float) and cfg.rate_per_second == 10.0
    assert cfg.burst == 2

    for bad_rate in (0, 0.0, -1, -0.5, float("nan"), float("inf"), float("-inf"), True, False, "5", None):
        with pytest.raises(ValidationError, match="rate_per_second"):
            RateLimitConfig(rate_per_second=bad_rate, burst=1)  # type: ignore[arg-type]

    for bad_burst in (0, -1, True, False, 1.5, "2", None):
        with pytest.raises(ValidationError, match="burst"):
            RateLimitConfig(rate_per_second=1.0, burst=bad_burst)  # type: ignore[arg-type]

    assert QueueConfig().rate_limit is None
    assert QueueConfig().max_concurrency is None
    with pytest.raises(ValidationError, match="rate_limit"):
        QueueConfig(rate_limit="bad")  # type: ignore[arg-type]
    for bad_conc in (0, -1, True, False, 1.5, "2"):
        with pytest.raises(ValidationError, match="max_concurrency"):
            QueueConfig(max_concurrency=bad_conc)  # type: ignore[arg-type]

    valid_q = QueueConfig(rate_limit=cfg, max_concurrency=4)
    assert valid_q.rate_limit == cfg
    assert valid_q.max_concurrency == 4

    default_msg = TaskMessage(id="m0", queue="jobs", payload={})
    assert default_msg.rate_limit_key is None
    assert SubmitRequest(queue="jobs", payload={}).rate_limit_key is None
    assert (
        PreparedSubmission(
            "m0", "jobs", b"{}", "ready", utc_now(), None, None, None, None, 3, "json", "1"
        ).rate_limit_key
        is None
    )

    for bad_key in ("", 123, True, b"tenant"):
        with pytest.raises(ValidationError, match="rate_limit_key"):
            TaskMessage(id="bad", queue="jobs", payload={}, rate_limit_key=bad_key)  # type: ignore[arg-type]
        with pytest.raises(ValidationError, match="rate_limit_key"):
            PreparedSubmission(
                "bad",
                "jobs",
                b"{}",
                "ready",
                utc_now(),
                None,
                None,
                None,
                None,
                3,
                "json",
                "1",
                rate_limit_key=bad_key,  # type: ignore[arg-type]
            )

    keyed_msg = TaskMessage(
        id="m1", queue="jobs", payload={"ok": 1}, rate_limit_key="tenant:alpha"
    )
    assert keyed_msg.clone().rate_limit_key == "tenant:alpha"
    assert keyed_msg.clone(rate_limit_key="tenant:beta").rate_limit_key == "tenant:beta"
    assert keyed_msg.clone(rate_limit_key=None).rate_limit_key is None

    async with make_broker(
        queues={"jobs": QueueConfig(rate_limit=RateLimitConfig(100.0, 10), max_concurrency=4)}
    ) as broker:
        assert broker.capabilities.rate_limit is True
        assert broker.capabilities.max_concurrency is True

        for bad_key in ("", 123, True):
            with pytest.raises(ValidationError, match="rate_limit_key"):
                await broker.submit(queue="jobs", payload={}, rate_limit_key=bad_key)  # type: ignore[arg-type]
            with pytest.raises(ValidationError, match="rate_limit_key"):
                await broker.submit(
                    SubmitRequest(queue="jobs", payload={}, rate_limit_key=bad_key)  # type: ignore[arg-type]
                )

        with pytest.raises(ValidationError, match="混用"):
            await broker.submit(
                SubmitRequest(queue="jobs", payload={}), rate_limit_key=None
            )

        batch_res = await broker.submit_many(
            [
                SubmitRequest(queue="jobs", payload={"i": 1}, rate_limit_key="k1"),
                SubmitRequest(queue="jobs", payload={"i": 2}, rate_limit_key=""),
            ],
            atomic=False,
        )
        assert batch_res[0].accepted is True
        assert isinstance(batch_res[1].error, ValidationError)

        res = await broker.submit(
            queue="jobs", payload={"i": 2}, rate_limit_key="tenant:1", max_attempts=2
        )
        inspected = await broker.inspect_message(res.message_id)
        assert inspected is not None and inspected.rate_limit_key == "tenant:1"

        cloned_sub = await broker.submit_from(keyed_msg)
        inspected_clone = await broker.inspect_message(cloned_sub.message_id)
        assert inspected_clone is not None and inspected_clone.rate_limit_key == "tenant:alpha"

        # Preserved across retry and DLQ replay.
        consumer = broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=10, poll_interval=0.005)
        )
        try:
            d1 = await consumer.__anext__()
            assert d1.message.rate_limit_key == "k1"
            assert await d1.ack() is FinishOutcome.ACKED

            d2 = await consumer.__anext__()
            assert d2.message.id == res.message_id
            assert d2.message.rate_limit_key == "tenant:1"
            assert await d2.retry(reason="transient") is FinishOutcome.RETRIED

            d2_retried = await consumer.__anext__()
            assert d2_retried.message.id == res.message_id
            assert d2_retried.message.rate_limit_key == "tenant:1"
            assert await d2_retried.reject(reason="dlq") is FinishOutcome.DEAD_LETTERED

            d3 = await consumer.__anext__()
            assert d3.message.rate_limit_key == "tenant:alpha"
            assert await d3.ack() is FinishOutcome.ACKED

            await broker.admin.replay_dead_letter("jobs", res.message_id)
            d2_replayed = await consumer.__anext__()
            assert d2_replayed.message.id == res.message_id
            assert d2_replayed.message.rate_limit_key == "tenant:1"
            assert await d2_replayed.ack() is FinishOutcome.ACKED
        finally:
            await consumer.close()

        # Preserved across EQ replay too.
        now_dt = await broker._now() if isinstance(broker, RedisBroker) else utc_now()
        exp_res = await broker.submit(
            queue="jobs",
            payload={"exp": 1},
            expires_at=now_dt - timedelta(seconds=1),
            rate_limit_key="exp-key",
        )
        await broker.admin.replay_expired(
            "jobs", exp_res.message_id, expires_at=now_dt + timedelta(seconds=30)
        )
        c2 = broker.consumer("jobs", options=ConsumerOptions(lease_seconds=10, poll_interval=0.005))
        try:
            replayed_exp = await c2.__anext__()
            assert replayed_exp.message.id == exp_res.message_id
            assert replayed_exp.message.rate_limit_key == "exp-key"
            assert await replayed_exp.ack() is FinishOutcome.ACKED
        finally:
            await c2.close()


class _RecordingMetrics:
    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self.observations: list[tuple[str, float, dict[str, str]]] = []

    async def increment(self, name: str, value: int = 1, **labels: str) -> None:
        self.counts[name] = self.counts.get(name, 0) + value

    async def observe(self, name: str, value: float, **labels: str) -> None:
        self.observations.append((name, value, dict(labels)))


class _RecordingEventSink:
    def __init__(self) -> None:
        self.events: list[TaskqxEvent] = []

    async def emit(self, event: TaskqxEvent) -> None:
        self.events.append(event)


@pytest.mark.asyncio
async def test_queue_rate_limit_burst_refill_lossless_deferral_and_observability(
    make_broker: Callable[..., Broker],
) -> None:
    middleware = Middleware()
    broker_events: list[BrokerEvent] = []
    middleware.add("event", broker_events.append)
    sink = _RecordingEventSink()
    metrics = _RecordingMetrics()

    async with make_broker(
        middleware=middleware,
        event_sink=sink,
        metrics=metrics,
        queues={
            "jobs": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=5.0, burst=2)),
            "worker-q": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=10.0, burst=2)),
        },
    ) as broker:
        submitted_ids = [
            (await broker.submit(queue="jobs", payload={"n": i})).message_id
            for i in range(4)
        ]

        consumer = broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01)
        )
        try:
            d1 = await _next_delivery(consumer)
            d2 = await _next_delivery(consumer)
            assert [d1.attempt, d2.attempt] == [1, 1]
            assert await d1.ack() is FinishOutcome.ACKED
            assert await d2.ack() is FinishOutcome.ACKED

            # Burst exhausted -> immediate claim returns None and defers remaining items cleanly.
            assert await broker._claim("jobs", "probe", 10.0) is None
            stats = await broker.inspect("jobs")
            assert stats.acked_total == 2
            assert stats.dead_letters == 0
            assert stats.delayed == 2
            assert stats.ready == 0
            assert metrics.counts.get("rate_limited_total", 0) >= 1
            rl_events = [e for e in sink.events if e.event_name == "rate_limited"]
            rl_broker_events = [e for e in broker_events if e.name == "rate_limited"]
            assert rl_events and rl_broker_events
            assert all(
                e.queue == "jobs"
                and e.status == "delayed"
                and e.reason == "rate_limit"
                and e.attempt == 0
                and e.message_id in submitted_ids
                for e in rl_events
            )
            assert (await broker.check_consistency("jobs")).consistent

            # Once tokens refill, deferred messages deliver with attempt=1 (unconsumed).
            d3 = await _next_delivery(consumer)
            d4 = await _next_delivery(consumer)
            assert [d3.attempt, d4.attempt] == [1, 1]
            assert await d3.ack() is FinishOutcome.ACKED
            assert await d4.ack() is FinishOutcome.ACKED
        finally:
            await consumer.close()

        final_stats = await broker.inspect("jobs")
        assert (final_stats.acked_total, final_stats.dead_letters, final_stats.delayed, final_stats.ready) == (4, 0, 0, 0)
        assert (await broker.check_consistency("jobs")).consistent

        # Worker throughput test: 6 tasks at rate=10/s, burst=2 -> >= 0.35s, zero loss.
        handled: list[int] = []
        done = asyncio.Event()

        async def worker_handler(msg: TaskMessage) -> None:
            handled.append(int(msg.payload["i"]))
            if len(handled) == 6:
                done.set()

        await broker.submit_many(
            [SubmitRequest(queue="worker-q", payload={"i": i}) for i in range(6)]
        )
        t0 = time.monotonic()
        worker = broker.worker(
            "worker-q",
            worker_handler,
            concurrency=3,
            options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01),
        )
        await worker.start()
        try:
            await asyncio.wait_for(done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)
        elapsed = time.monotonic() - t0
        assert elapsed >= 0.35
        assert sorted(handled) == list(range(6))
        w_stats = await broker.inspect("worker-q")
        assert (w_stats.acked_total, w_stats.dead_letters) == (6, 0)
        assert (await broker.check_consistency("worker-q")).consistent


@pytest.mark.asyncio
async def test_per_rate_limit_key_isolation_prevents_head_of_line_starvation(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker(
        queues={
            "jobs": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=0.5, burst=1)),
            "retry-rl": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=0.5, burst=1)),
        }
    ) as broker:
        hot_ids: list[str] = []
        for idx in range(5):
            res = await broker.submit(
                queue="jobs",
                payload={"kind": "hot", "idx": idx},
                priority=10,
                rate_limit_key="hot",
            )
            hot_ids.append(res.message_id)
        await broker.submit(
            queue="jobs", payload={"kind": "cold"}, priority=1, rate_limit_key="cold"
        )
        await broker.submit(
            queue="jobs", payload={"kind": "sentinel-name"}, priority=1, rate_limit_key="__queue__"
        )
        await broker.submit(
            queue="jobs", payload={"kind": "unkeyed"}, priority=0, rate_limit_key=None
        )

        consumer = broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01)
        )
        try:
            # First delivery is hot-0 (burst=1). Next 3 deliveries MUST immediately be the
            # independent healthy keys (cold, __queue__, unkeyed) without waiting 2s for hot.
            seen: list[tuple[str, str | None]] = []
            for _ in range(4):
                delivery = await _next_delivery(consumer, timeout=0.6)
                seen.append((delivery.message.payload["kind"], delivery.message.rate_limit_key))
                assert delivery.attempt == 1
                assert await delivery.ack() is FinishOutcome.ACKED

            assert seen[0] == ("hot", "hot")
            assert {item for item in seen[1:]} == {
                ("cold", "cold"),
                ("sentinel-name", "__queue__"),
                ("unkeyed", None),
            }
        finally:
            await consumer.close()

        stats = await broker.inspect("jobs")
        assert (stats.acked_total, stats.ready, stats.delayed, stats.dead_letters) == (4, 0, 4, 0)
        assert (await broker.check_consistency("jobs")).consistent

        # Deferred rate-limited messages remain cancellable cleanly.
        cancel_res = await broker.cancel_message(hot_ids[-1], reason="no_longer_needed")
        assert cancel_res.cancelled and cancel_res.status is MessageStatus.CANCELLED
        assert (await broker.inspect("jobs")).delayed == 3
        assert (await broker.check_consistency("jobs")).consistent

        # Retrying a keyed message preserves rate_limit_key and respects that key's bucket.
        retried_sub = await broker.submit(
            queue="retry-rl", payload={"kind": "retry"}, rate_limit_key="rk", max_attempts=3
        )
        c_retry = broker.consumer(
            "retry-rl", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01)
        )
        try:
            first_try = await _next_delivery(c_retry, timeout=1.0)
            assert first_try.message.id == retried_sub.message_id
            assert await first_try.retry(reason="transient") is FinishOutcome.RETRIED

            # Bucket "rk" is exhausted -> immediate claim defers it without bumping attempt.
            assert await broker._claim("retry-rl", "probe", 10.0) is None
            retry_state = await broker.inspect("retry-rl")
            assert (retry_state.delayed, retry_state.ready, retry_state.dead_letters) == (1, 0, 0)

            # Unrelated key in the same queue still delivers immediately.
            await broker.submit(
                queue="retry-rl", payload={"kind": "healthy"}, rate_limit_key="other"
            )
            healthy_delivery = await _next_delivery(c_retry, timeout=0.6)
            assert healthy_delivery.message.payload["kind"] == "healthy"
            assert await healthy_delivery.ack() is FinishOutcome.ACKED
        finally:
            await c_retry.close()


@pytest.mark.asyncio
async def test_max_concurrency_caps_global_inflight_across_concurrent_workers(
    make_broker: Callable[..., Broker], tmp_path: Path
) -> None:
    middleware = Middleware()
    sink = _RecordingEventSink()
    metrics = _RecordingMetrics()
    shared_db = tmp_path / "shared-max-conc.db"
    shared_ns = f"taskqx-mc-{uuid4()}"
    queues = {
        "jobs": QueueConfig(max_concurrency=2),
        "combo": QueueConfig(
            max_concurrency=1,
            rate_limit=RateLimitConfig(rate_per_second=1.0, burst=1),
        ),
    }

    async with (
        make_broker(
            database=shared_db,
            namespace=shared_ns,
            middleware=middleware,
            event_sink=sink,
            metrics=metrics,
            queues=queues,
        ) as broker1,
        make_broker(
            database=shared_db,
            namespace=shared_ns,
            queues=queues,
        ) as broker2,
    ):
        await broker1.submit_many(
            [SubmitRequest(queue="jobs", payload={"i": i}) for i in range(10)]
        )

        active = 0
        max_active = 0
        seen: list[int] = []
        done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            try:
                await asyncio.sleep(0.04)
                seen.append(int(msg.payload["i"]))
                if len(seen) == 10:
                    done.set()
            finally:
                active -= 1

        w1 = broker1.worker(
            "jobs",
            handler,
            concurrency=4,
            options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01),
        )
        w2 = broker2.worker(
            "jobs",
            handler,
            concurrency=4,
            options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01),
        )
        await w1.start()
        await w2.start()
        try:
            await asyncio.wait_for(done.wait(), timeout=5.0)
        finally:
            await asyncio.wait_for(w1.close(), timeout=2.0)
            await asyncio.wait_for(w2.close(), timeout=2.0)

        assert 1 <= max_active <= 2
        assert sorted(seen) == list(range(10))
        stats = await broker1.inspect("jobs")
        assert (
            stats.acked_total,
            stats.dead_letters,
            stats.leased,
            stats.ready,
            stats.delayed,
        ) == (10, 0, 0, 0, 0)
        assert metrics.counts.get("rate_limited_total", 0) >= 1
        mc_events = [
            e
            for e in sink.events
            if e.event_name == "rate_limited" and e.queue == "jobs"
        ]
        assert mc_events
        assert all(
            e.reason == "max_concurrency"
            and e.status == "delayed"
            and e.attempt == 0
            for e in mc_events
        )
        assert (await broker1.check_consistency("jobs")).consistent

        # Combined max_concurrency + rate_limit: concurrency block must not burn refilled token.
        await broker1.submit(queue="combo", payload={"step": 1})
        await broker1.submit(queue="combo", payload={"step": 2})
        c1 = broker1.consumer(
            "combo", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01)
        )
        try:
            first = await _next_delivery(c1, timeout=1.0)
            assert first.message.payload["step"] == 1
            # Let the 1/s token refill while first delivery still holds the sole concurrency slot.
            await asyncio.sleep(1.05)
            # Competing broker hits max_concurrency=1; must not consume the refilled token.
            assert await broker2._claim("combo", "peer", 10.0) is None
            assert await first.ack() is FinishOutcome.ACKED

            # Second message claims in << 1.0s because the refilled token was preserved.
            second = await _next_delivery(c1, timeout=0.35)
            assert second.message.payload["step"] == 2
            assert second.attempt == 1
            assert await second.ack() is FinishOutcome.ACKED
        finally:
            await c1.close()
        assert (await broker1.check_consistency("combo")).consistent


@pytest.mark.asyncio
async def test_multi_queue_worker_does_not_starve_healthy_queue_when_peer_rate_limited(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker(
        queues={
            "capped": QueueConfig(
                rate_limit=RateLimitConfig(rate_per_second=0.5, burst=1)
            ),
            "healthy": QueueConfig(),
        }
    ) as broker:
        await broker.submit_many(
            [SubmitRequest(queue="capped", payload={"i": i}) for i in range(4)]
        )
        await broker.submit_many(
            [SubmitRequest(queue="healthy", payload={"i": i}) for i in range(4)]
        )
        seen: list[tuple[str, int]] = []
        healthy_done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            seen.append((msg.queue, int(msg.payload["i"])))
            if sum(1 for q, _ in seen if q == "healthy") == 4:
                healthy_done.set()

        worker = broker.worker(
            ["capped", "healthy"],
            handler,
            scheduling_policy="strict_priority",
            concurrency=2,
            options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.01),
        )
        await worker.start()
        try:
            await asyncio.wait_for(healthy_done.wait(), timeout=1.0)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert sum(1 for q, _ in seen if q == "healthy") == 4
        assert sum(1 for q, _ in seen if q == "capped") == 1
        assert (await broker.inspect("capped")).delayed == 3
        assert (await broker.check_consistency("capped")).consistent
        assert (await broker.check_consistency("healthy")).consistent
