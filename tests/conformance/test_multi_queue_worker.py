"""Cross-backend conformance tests for single-worker multi-queue consumption."""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    BrokerClosedError,
    ConsumerOptions,
    HandleContext,
    HandleNext,
    HandlerTimeoutError,
    Middleware,
    QueueConfig,
    QueueSchedulingPolicy,
    QueueSpec,
    RedisBroker,
    RetryPolicy,
    SQLiteBroker,
    TaskMessage,
    TaskWorker,
    ValidationError,
)
from taskqx.broker.redis_calls import redis_cluster_slot

Broker = SQLiteBroker | RedisBroker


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

    async def xreadgroup(
        self, groupname: str, consumername: str, streams: dict[Any, Any], *args: Any, **kwargs: Any
    ) -> Any:
        self._assert_single_slot("XREADGROUP", tuple(streams.keys()))
        return await self._client.xreadgroup(
            groupname, consumername, streams, *args, **kwargs
        )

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
                else tmp_path / f"multi-queue-{db_counter}.db"
            )
            instance: Broker = SQLiteBroker(db_path, **kwargs)
            created.append(instance)
            return instance
        redis_async = pytest.importorskip("redis.asyncio")
        namespace = str(
            ns_override if ns_override is not None else f"taskqx-mq-{uuid4()}"
        )
        if namespace not in namespaces:
            namespaces.append(namespace)
        client = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        if backend == "redis-cluster":
            client = _CrossSlotEnforcingProxy(client)
            kwargs.setdefault("cluster_mode", True)
        instance = RedisBroker(
            client, namespace=namespace, pending_recovery_seconds=0.0, **kwargs
        )
        created.append(instance)
        return instance

    try:
        yield _factory
    finally:
        for instance in created:
            await instance.close()
        if namespaces:
            redis_async = pytest.importorskip("redis.asyncio")
            cleanup = redis_async.Redis.from_url(
                "redis://127.0.0.1:6379/2", decode_responses=True
            )
            try:
                for ns in namespaces:
                    for pattern in (f"{ns}:*", f"{{{ns}:queue:*}}:*"):
                        keys = [
                            key async for key in cleanup.scan_iter(match=pattern)
                        ]
                        if keys:
                            await cleanup.unlink(*keys)
            finally:
                await cleanup.aclose()


async def _wait_acked(broker: Broker, queue: str, expected: int, *, timeout: float = 3.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while (await broker.inspect(queue)).acked_total < expected:
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"queue {queue!r} did not reach acked={expected}")
        await asyncio.sleep(0.005)


def test_multi_queue_types_and_validation() -> None:
    assert QueueSchedulingPolicy.STRICT_PRIORITY == "strict_priority"
    assert QueueSchedulingPolicy.WEIGHTED == "weighted"

    async def noop(_message: TaskMessage) -> None:
        pass

    broker = SQLiteBroker()

    # Single-queue compatibility.
    single = broker.worker("jobs", noop)
    assert single.queue == "jobs"
    assert single.queues == ("jobs",)
    assert single.scheduling_policy is QueueSchedulingPolicy.STRICT_PRIORITY

    # Sequence of queue names defaults to strict_priority.
    seq_worker = broker.worker(["high", "medium", "low"], noop)
    assert seq_worker.queues == ("high", "medium", "low")
    assert seq_worker.scheduling_policy is QueueSchedulingPolicy.STRICT_PRIORITY

    # Sequence of QueueSpec without weights works in strict_priority.
    spec_strict = broker.worker([QueueSpec("high"), QueueSpec("low")], noop)
    assert spec_strict.queues == ("high", "low")
    assert spec_strict.scheduling_policy is QueueSchedulingPolicy.STRICT_PRIORITY

    # Sequence of queue names with explicit weighted policy assigns unit weights.
    seq_weighted = broker.worker(
        ["a", "b"], noop, scheduling_policy="weighted"
    )
    assert seq_weighted.scheduling_policy is QueueSchedulingPolicy.WEIGHTED
    assert seq_weighted.queue_specs == (
        QueueSpec("a", weight=1),
        QueueSpec("b", weight=1),
    )

    # Mapping of weights defaults to weighted policy.
    map_worker = broker.worker({"high": 3, "low": 1}, noop)
    assert map_worker.queues == ("high", "low")
    assert map_worker.scheduling_policy is QueueSchedulingPolicy.WEIGHTED
    assert map_worker.queue_specs == (
        QueueSpec("high", weight=3),
        QueueSpec("low", weight=1),
    )

    # Sequence of weighted QueueSpecs defaults to weighted policy.
    spec_weighted = TaskWorker(
        broker,
        [QueueSpec("high", weight=2.5), QueueSpec("low", weight=0.5)],
        noop,
        concurrency=2,
    )
    assert spec_weighted.scheduling_policy is QueueSchedulingPolicy.WEIGHTED
    assert spec_weighted.queues == ("high", "low")

    # Invalid QueueSpec values raise ValidationError.
    for bad_weight in (0, -1, -0.5, True, False, float("nan"), float("inf"), "2"):
        with pytest.raises(ValidationError):
            QueueSpec("q", weight=bad_weight)  # type: ignore[arg-type]

    for bad_queue_input in (
        [],
        (),
        {},
        b"jobs",
        {"a", "b"},
        ["a", "a"],
        [QueueSpec("a"), "a"],
        ["bad name"],
        [""],
        {"a": 0},
        {"a": -2},
        {"a": True},
        {"a": float("nan")},
        {"a": float("inf")},
        123,
    ):
        with pytest.raises(ValidationError):
            broker.worker(bad_queue_input, noop)  # type: ignore[arg-type]

    # Invalid policy or incompatible weighted input + strict_priority.
    for bad_policy in ("round_robin", "", 123):
        with pytest.raises(ValidationError):
            broker.worker(
                ["a", "b"],
                noop,
                scheduling_policy=bad_policy,  # type: ignore[arg-type]
            )

    with pytest.raises(ValidationError):
        broker.worker(
            {"a": 2, "b": 1},
            noop,
            scheduling_policy=QueueSchedulingPolicy.STRICT_PRIORITY,
        )
    with pytest.raises(ValidationError):
        broker.worker(
            [QueueSpec("a", weight=2), QueueSpec("b", weight=1)],
            noop,
            scheduling_policy="strict_priority",
        )

    # Legacy names respect broker setting and invalid concurrency (including bool) fails.
    legacy_broker = SQLiteBroker(allow_legacy_names=True)
    legacy_worker = legacy_broker.worker([".legacy", "normal"], noop)
    assert legacy_worker.queues == (".legacy", "normal")

    with pytest.raises(ValidationError):
        TaskWorker(broker, ["a", "b"], noop, concurrency=True)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        TaskWorker(broker, ["a", "b"], noop, concurrency=0)


@pytest.mark.asyncio
async def test_multi_queue_strict_priority_drains_higher_priority_first(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker() as broker:
        for idx in range(3):
            await broker.submit(queue="low", payload={"idx": idx})
        for idx in range(3):
            await broker.submit(queue="medium", payload={"idx": idx})
        for idx in range(3):
            await broker.submit(queue="high", payload={"idx": idx})

        seen: list[tuple[str, int]] = []
        all_done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            seen.append((msg.queue, int(msg.payload["idx"])))
            if len(seen) == 9:
                all_done.set()

        worker = broker.worker(
            ["high", "medium", "low"],
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(all_done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert [q for q, _ in seen] == [
            "high",
            "high",
            "high",
            "medium",
            "medium",
            "medium",
            "low",
            "low",
            "low",
        ]

        # Dynamic preemption: while draining "low", newly submitted "high" messages preempt remaining "low".
        seen.clear()
        low_started = asyncio.Event()
        release_low = asyncio.Event()
        phase2_done = asyncio.Event()

        async def preempt_handler(msg: TaskMessage) -> None:
            seen.append((msg.queue, int(msg.payload["idx"])))
            if msg.queue == "low" and msg.payload["idx"] == 0:
                low_started.set()
                await release_low.wait()
            if len(seen) == 6:
                phase2_done.set()

        for idx in range(4):
            await broker.submit(queue="low", payload={"idx": idx})

        runner = asyncio.create_task(
            broker.run(
                ["high", "low"],
                preempt_handler,
                concurrency=1,
                scheduling_policy=QueueSchedulingPolicy.STRICT_PRIORITY,
                options=ConsumerOptions(poll_interval=0.002),
            )
        )
        try:
            await asyncio.wait_for(low_started.wait(), timeout=3.0)
            await broker.submit(queue="high", payload={"idx": 100})
            await broker.submit(queue="high", payload={"idx": 101})
            release_low.set()
            await asyncio.wait_for(phase2_done.wait(), timeout=3.0)
        finally:
            release_low.set()
            runner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(runner, timeout=2.0)

        assert [q for q, _ in seen] == [
            "low",
            "high",
            "high",
            "low",
            "low",
            "low",
        ]


@pytest.mark.asyncio
async def test_multi_queue_weighted_proportional_fairness_and_no_starvation(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker() as broker:
        # 1. Weighted 3:1 backlog: low-weight queue is never starved and receives proportional share.
        for idx in range(12):
            await broker.submit(queue="high", payload={"idx": idx})
            await broker.submit(queue="low", payload={"idx": idx})

        seen: list[str] = []
        done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            seen.append(msg.queue)
            if len(seen) == 24:
                done.set()

        worker = broker.worker(
            {"high": 3, "low": 1},
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert seen[:8].count("high") == 6
        assert seen[:8].count("low") == 2
        assert seen[:16].count("high") == 12
        assert seen[:16].count("low") == 4

        # 2. Equal weights via sequence + scheduling_policy="weighted".
        seen.clear()
        eq_done = asyncio.Event()
        for idx in range(4):
            await broker.submit(queue="qa", payload={"idx": idx})
            await broker.submit(queue="qb", payload={"idx": idx})

        async def eq_handler(msg: TaskMessage) -> None:
            seen.append(msg.queue)
            if len(seen) == 8:
                eq_done.set()

        eq_worker = broker.worker(
            ["qa", "qb"],
            eq_handler,
            concurrency=1,
            scheduling_policy="weighted",
            options=ConsumerOptions(poll_interval=0.002),
        )
        await eq_worker.start()
        try:
            await asyncio.wait_for(eq_done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(eq_worker.close(), timeout=2.0)

        assert seen == ["qa", "qb", "qa", "qb", "qa", "qb", "qa", "qb"]

        # 3. Anti-starvation after one queue was empty: idle queue does not build phantom debt/credit.
        seen.clear()
        for idx in range(9):
            await broker.submit(queue="high", payload={"phase": "warmup", "idx": idx})

        warmup_done = asyncio.Event()
        burst_release = asyncio.Event()
        burst_done = asyncio.Event()

        async def anti_starve_handler(msg: TaskMessage) -> None:
            seen.append(msg.queue)
            if msg.payload.get("phase") == "warmup" and len(seen) == 9:
                warmup_done.set()
                await burst_release.wait()
            if msg.payload.get("phase") == "burst" and len(seen) == 21:
                burst_done.set()

        anti_worker = broker.worker(
            [QueueSpec("high", weight=3), QueueSpec("low", weight=1)],
            anti_starve_handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await anti_worker.start()
        try:
            await asyncio.wait_for(warmup_done.wait(), timeout=3.0)
            for idx in range(9):
                await broker.submit(queue="high", payload={"phase": "burst", "idx": idx})
            for idx in range(3):
                await broker.submit(queue="low", payload={"phase": "burst", "idx": idx})
            burst_release.set()
            await asyncio.wait_for(burst_done.wait(), timeout=3.0)
        finally:
            burst_release.set()
            await asyncio.wait_for(anti_worker.close(), timeout=2.0)

        burst_window = seen[9:]
        assert burst_window[:4].count("high") == 3
        assert burst_window[:4].count("low") == 1
        assert burst_window[:8].count("high") == 6
        assert burst_window[:8].count("low") == 2

        # 4. 3-queue fractional weights (1.5 : 1.0 : 0.5 == 3 : 2 : 1) deliver proportional shares.
        seen.clear()
        frac_done = asyncio.Event()
        for idx in range(6):
            await broker.submit(queue="qa", payload={"idx": idx})
            await broker.submit(queue="qb", payload={"idx": idx})
            await broker.submit(queue="qc", payload={"idx": idx})

        async def frac_handler(msg: TaskMessage) -> None:
            seen.append(msg.queue)
            if len(seen) == 18:
                frac_done.set()

        frac_worker = broker.worker(
            {"qa": 1.5, "qb": 1.0, "qc": 0.5},
            frac_handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await frac_worker.start()
        try:
            await asyncio.wait_for(frac_done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(frac_worker.close(), timeout=2.0)

        assert seen[:6].count("qa") == 3
        assert seen[:6].count("qb") == 2
        assert seen[:6].count("qc") == 1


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


@pytest.mark.asyncio
async def test_multi_queue_shares_unified_concurrency_cap_and_tracks_in_flight_metrics(
    make_broker: Callable[..., Broker],
) -> None:
    metrics = _GaugeMetricsRecorder()
    async with make_broker(metrics=metrics) as broker:
        for q in ("q1", "q2", "q3"):
            for idx in range(4):
                await broker.submit(queue=q, payload={"queue": q, "idx": idx})

        active = 0
        peak_active = 0
        entered = 0
        barrier_ready = asyncio.Event()
        release = asyncio.Event()
        completed = 0
        all_done = asyncio.Event()

        async def handler(_msg: TaskMessage) -> None:
            nonlocal active, peak_active, entered, completed
            active += 1
            entered += 1
            peak_active = max(peak_active, active)
            try:
                if entered <= 3:
                    if active == 3:
                        barrier_ready.set()
                    await release.wait()
            finally:
                active -= 1
                completed += 1
                if completed == 12:
                    all_done.set()

        worker = broker.worker(
            {"q1": 3, "q2": 2, "q3": 1},
            handler,
            concurrency=3,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(barrier_ready.wait(), timeout=3.0)
            await asyncio.sleep(0.03)
            assert peak_active == 3
            total_leased = sum(
                [(await broker.inspect(q)).leased for q in ("q1", "q2", "q3")]
            )
            assert total_leased == 3
            release.set()
            await asyncio.wait_for(all_done.wait(), timeout=3.0)
            for q in ("q1", "q2", "q3"):
                await _wait_acked(broker, q, 4)
        finally:
            release.set()
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert peak_active == 3
        for q in ("q1", "q2", "q3"):
            q_gauges = [
                value
                for name, value, labels in metrics.gauges
                if name == "worker_in_flight" and labels == {"queue": q}
            ]
            assert q_gauges and q_gauges[0] == 0.0 and q_gauges[-1] == 0.0
            proc_durations = [
                value
                for name, value, labels in metrics.observations
                if name == "processing_duration" and labels == {"queue": q}
            ]
            assert len(proc_durations) == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy",
    [QueueSchedulingPolicy.STRICT_PRIORITY, QueueSchedulingPolicy.WEIGHTED],
)
async def test_multi_queue_skips_paused_and_empty_queues_and_resumes_cleanly(
    make_broker: Callable[..., Broker],
    policy: QueueSchedulingPolicy,
) -> None:
    async with make_broker() as broker:
        await broker.pause_queue("high")
        for idx in range(3):
            await broker.submit(queue="high", payload={"idx": idx})
            await broker.submit(queue="low", payload={"idx": idx})

        seen: list[tuple[str, int]] = []
        low_batch_done = asyncio.Event()
        low_extra_done = asyncio.Event()
        high_done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            seen.append((msg.queue, int(msg.payload["idx"])))
            if sum(1 for q, _ in seen if q == "low") >= 3:
                low_batch_done.set()
            if msg.queue == "low" and msg.payload["idx"] == 99:
                low_extra_done.set()
            if sum(1 for q, _ in seen if q == "high") >= 3:
                high_done.set()

        target = (
            ["high", "low"]
            if policy is QueueSchedulingPolicy.STRICT_PRIORITY
            else {"high": 3, "low": 1}
        )
        worker = broker.worker(
            target,
            handler,
            concurrency=2,
            scheduling_policy=policy,
            options=ConsumerOptions(poll_interval=0.005),
        )
        await worker.start()
        try:
            await asyncio.wait_for(low_batch_done.wait(), timeout=3.0)
            await _wait_acked(broker, "low", 3)
            await asyncio.sleep(0.05)
            high_stats = await broker.inspect("high")
            assert high_stats.ready == 3
            assert high_stats.acked_total == 0
            assert all(q == "low" for q, _ in seen)

            # While worker is idle with "high" paused and "low" empty, new "low" submits still wake immediately.
            await broker.submit(queue="low", payload={"idx": 99})
            await asyncio.wait_for(low_extra_done.wait(), timeout=2.0)
            await _wait_acked(broker, "low", 4)
            assert (await broker.inspect("high")).acked_total == 0

            # Resuming "high" drains all buffered high-priority messages promptly.
            await broker.resume_queue("high")
            await asyncio.wait_for(high_done.wait(), timeout=3.0)
            await _wait_acked(broker, "high", 3)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert (await broker.check_consistency("high")).consistent
        assert (await broker.check_consistency("low")).consistent


@pytest.mark.asyncio
async def test_multi_queue_preserves_handler_timeout_priority_and_around_handle(
    make_broker: Callable[..., Broker],
) -> None:
    trace: list[str] = []
    middleware = Middleware()

    async def broker_interceptor(ctx: HandleContext, call_next: HandleNext) -> None:
        trace.append(f"broker_in:{ctx.queue}:{ctx.message.payload['kind']}")
        try:
            await call_next()
        finally:
            trace.append(f"broker_out:{ctx.queue}:{ctx.message.payload['kind']}")

    async def worker_interceptor(ctx: HandleContext, call_next: HandleNext) -> None:
        trace.append(f"worker_in:{ctx.queue}:{ctx.message.payload['kind']}")
        await call_next()
        trace.append(f"worker_out:{ctx.queue}:{ctx.message.payload['kind']}")

    middleware.add_around_handle(broker_interceptor)

    queues_cfg = {
        "short": QueueConfig(
            handler_timeout=timedelta(seconds=0.04),
            retry_policy=RetryPolicy(max_attempts=1),
        ),
        "long": QueueConfig(
            handler_timeout=timedelta(seconds=5.0),
            retry_policy=RetryPolicy(max_attempts=2),
        ),
    }

    async with make_broker(middleware=middleware, queues=queues_cfg) as broker:
        await broker.submit(queue="short", payload={"kind": "hang"})
        await broker.submit(queue="long", payload={"kind": "slow_ok"})

        async def handler(msg: TaskMessage) -> None:
            if msg.payload["kind"] == "hang":
                await asyncio.Event().wait()
            if msg.payload["kind"] == "slow_ok":
                await asyncio.sleep(0.10)

        worker = broker.worker(
            ["short", "long"],
            handler,
            concurrency=2,
            around_handle=[worker_interceptor],
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            deadline = asyncio.get_running_loop().time() + 3.0
            while True:
                s_stats = await broker.inspect("short")
                l_stats = await broker.inspect("long")
                if s_stats.dead_letters == 1 and l_stats.acked_total == 1:
                    break
                if asyncio.get_running_loop().time() >= deadline:
                    raise AssertionError(f"unexpected stats: {s_stats}, {l_stats}")
                await asyncio.sleep(0.005)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        letters = await broker.admin.list_dead_letters("short")
        assert len(letters) == 1
        assert HandlerTimeoutError.__name__ in (letters[0].reason or "")

        # Onion order preserved on both normal ("long") and timeout ("short") paths.
        assert "broker_in:long:slow_ok" in trace
        assert "worker_in:long:slow_ok" in trace
        assert trace.index("broker_in:long:slow_ok") < trace.index("worker_in:long:slow_ok")
        assert trace.index("worker_out:long:slow_ok") < trace.index("broker_out:long:slow_ok")
        assert trace.index("broker_in:short:hang") < trace.index("worker_in:short:hang")
        assert "broker_out:short:hang" in trace

        # Explicit worker(handler_timeout=...) overrides QueueConfig across all queues.
        await broker.submit(queue="long", payload={"kind": "hang"})
        override_worker = broker.worker(
            ["short", "long"],
            handler,
            concurrency=1,
            handler_timeout=0.03,
            retry_policy=RetryPolicy(max_attempts=1),
            options=ConsumerOptions(poll_interval=0.002),
        )
        await override_worker.start()
        try:
            deadline = asyncio.get_running_loop().time() + 3.0
            while (await broker.inspect("long")).dead_letters < 1:
                if asyncio.get_running_loop().time() >= deadline:
                    raise AssertionError("long queue override timeout did not DLQ")
                await asyncio.sleep(0.005)
        finally:
            await asyncio.wait_for(override_worker.close(), timeout=2.0)


@pytest.mark.asyncio
async def test_multi_queue_graceful_shutdown_drain_timeout_and_cancel(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker() as broker:
        # 1. Graceful close(timeout=...) drains active handlers on both queues without claiming extras.
        for q in ("q1", "q2"):
            await broker.submit(queue=q, payload={"step": "active"})
            await broker.submit(queue=q, payload={"step": "extra"})

        both_started = asyncio.Event()
        release = asyncio.Event()
        started_queues: list[str] = []
        handled: list[tuple[str, str]] = []

        async def drain_handler(msg: TaskMessage) -> None:
            started_queues.append(msg.queue)
            if len(started_queues) == 2:
                both_started.set()
            await release.wait()
            handled.append((msg.queue, str(msg.payload["step"])))

        worker = broker.worker(
            {"q1": 1, "q2": 1},
            drain_handler,
            concurrency=2,
            options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(both_started.wait(), timeout=3.0)
            close_task = asyncio.create_task(worker.close(timeout=1.0))
            await asyncio.sleep(0.03)
            assert not close_task.done()
            release.set()
            await asyncio.wait_for(close_task, timeout=2.0)
        finally:
            release.set()
            await asyncio.wait_for(worker.close(), timeout=1.0)

        assert sorted(handled) == [("q1", "active"), ("q2", "active")]
        assert (await broker.inspect("q1")).acked_total == 1
        assert (await broker.inspect("q2")).acked_total == 1
        assert (await broker.inspect("q1")).ready == 1
        assert (await broker.inspect("q2")).ready == 1

        # 2. Timed-out run(shutdown_timeout=...) cancels hung handlers across queues without faking ACK.
        hung_started = 0
        both_hung = asyncio.Event()
        hung_cancelled = 0

        async def hung_handler(_msg: TaskMessage) -> None:
            nonlocal hung_started, hung_cancelled
            hung_started += 1
            if hung_started == 2:
                both_hung.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                hung_cancelled += 1
                raise

        timeout_worker = broker.worker(
            ["q1", "q2"],
            hung_handler,
            concurrency=2,
            options=ConsumerOptions(lease_seconds=0.1, poll_interval=0.002),
        )
        runner = asyncio.create_task(
            timeout_worker.run(shutdown_timeout=0.04)
        )
        try:
            await asyncio.wait_for(both_hung.wait(), timeout=3.0)
            await asyncio.wait_for(timeout_worker.close(timeout=0.04), timeout=1.0)
            await asyncio.wait_for(runner, timeout=1.0)
        finally:
            if not runner.done():
                runner.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await runner

        assert hung_cancelled == 2
        # Extras were cancelled while active (never faked ACK).
        assert (await broker.inspect("q1")).acked_total == 1
        assert (await broker.inspect("q2")).acked_total == 1


@pytest.mark.asyncio
async def test_multi_queue_isolates_transient_claim_faults_and_exits_on_broker_closed(
    make_broker: Callable[..., Broker],
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with make_broker() as broker:
        await broker.submit(queue="flaky", payload={"secret": "never-log-secret", "q": "flaky"})
        await broker.submit(queue="healthy", payload={"q": "healthy"})

        flaky_failures = 3
        original_consumer = broker.consumer

        class _SingleQueueFaultyConsumer:
            def __init__(self, inner: Any, queue: str) -> None:
                self._inner = inner
                self._queue = queue

            async def start(self) -> None:
                await self._inner.start()

            async def close(self) -> None:
                await self._inner.close()

            def __aiter__(self) -> Any:
                return self

            async def __anext__(self) -> Any:
                return await self._inner.__anext__()

            async def _claim_once(self) -> Any:
                nonlocal flaky_failures
                if self._queue == "flaky" and flaky_failures > 0:
                    flaky_failures -= 1
                    raise ConnectionError("flaky queue blip")
                return await self._inner._claim_once()

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

        class _SelectiveFaultyBrokerProxy:
            def __init__(self, inner: Broker) -> None:
                self._inner = inner

            def consumer(
                self,
                queue: str,
                *,
                consumer_id: str | None = None,
                options: ConsumerOptions | None = None,
            ) -> Any:
                return _SingleQueueFaultyConsumer(
                    original_consumer(queue, consumer_id=consumer_id, options=options),
                    queue,
                )

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

        proxy: Any = _SelectiveFaultyBrokerProxy(broker)
        seen: list[str] = []
        healthy_done = asyncio.Event()
        all_done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            seen.append(msg.queue)
            if msg.queue == "healthy":
                healthy_done.set()
            if len(seen) == 2:
                all_done.set()

        caplog.set_level(logging.WARNING, logger="taskqx.worker")
        worker = TaskWorker(
            proxy,
            ["flaky", "healthy"],
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            # Healthy queue succeeds immediately even while "flaky" is backing off.
            await asyncio.wait_for(healthy_done.wait(), timeout=0.5)
            await asyncio.wait_for(all_done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert seen == ["healthy", "flaky"]
        assert "never-log-secret" not in caplog.text
        claim_warnings = [
            r
            for r in caplog.records
            if r.name == "taskqx.worker"
            and r.levelno == logging.WARNING
            and r.__dict__.get("action") == "claim"
        ]
        assert len(claim_warnings) == 3
        assert all(r.__dict__.get("queue") == "flaky" for r in claim_warnings)

        # BrokerClosedError during multi-queue claim exits run() immediately.
        class _ClosedConsumer:
            async def start(self) -> None:
                pass

            async def close(self) -> None:
                pass

            def __aiter__(self) -> Any:
                return self

            async def __anext__(self) -> Any:
                raise BrokerClosedError("closed")

            async def _claim_once(self) -> Any:
                raise BrokerClosedError("closed")

        class _ClosedBrokerProxy:
            def __init__(self, inner: Broker) -> None:
                self._inner = inner

            def consumer(self, *_args: Any, **_kwargs: Any) -> Any:
                return _ClosedConsumer()

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

        closed_worker = TaskWorker(
            _ClosedBrokerProxy(broker),  # type: ignore[arg-type]
            ["flaky", "healthy"],
            handler,
            concurrency=1,
        )
        with pytest.raises(BrokerClosedError):
            await asyncio.wait_for(closed_worker.run(), timeout=1.0)


@pytest.mark.asyncio
async def test_multi_queue_isolates_lease_lost_and_handles_signals(
    make_broker: Callable[..., Broker],
) -> None:
    metrics = _GaugeMetricsRecorder()
    async with make_broker(metrics=metrics) as broker:
        attempts: dict[str, int] = {}
        done = asyncio.Event()

        async def handler(msg: TaskMessage) -> None:
            attempts[msg.queue] = attempts.get(msg.queue, 0) + 1
            if msg.queue == "q1" and attempts["q1"] == 1:
                await asyncio.sleep(0.06)
                return
            if attempts.get("q1", 0) >= 2 and attempts.get("q2", 0) >= 1:
                done.set()

        await broker.submit(queue="q1", payload={"k": 1})
        await broker.submit(queue="q2", payload={"k": 2})

        worker = broker.worker(
            ["q1", "q2"],
            handler,
            concurrency=1,
            heartbeat_seconds=10.0,
            options=ConsumerOptions(lease_seconds=0.02, poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(done.wait(), timeout=3.0)
            await _wait_acked(broker, "q1", 1)
            await _wait_acked(broker, "q2", 1)
        finally:
            await asyncio.wait_for(worker.close(), timeout=2.0)

        assert attempts["q1"] == 2
        assert attempts["q2"] == 1
        assert [
            v for name, v, _ in metrics.increments if name == "lease_lost_total"
        ] == [1]

        # Signal handling across multi-queue broker.run(..., handle_signals=True).
        started = asyncio.Event()
        release = asyncio.Event()

        async def sig_handler(_msg: TaskMessage) -> None:
            started.set()
            await release.wait()

        await broker.submit(queue="q1", payload={"sig": True})
        runner = asyncio.create_task(
            broker.run(
                ["q1", "q2"],
                sig_handler,
                concurrency=2,
                shutdown_timeout=1.0,
                handle_signals=True,
                options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
            )
        )
        try:
            await asyncio.wait_for(started.wait(), timeout=2.0)
            signal.raise_signal(signal.SIGINT)
            await asyncio.sleep(0.03)
            assert not runner.done()
            release.set()
            await asyncio.wait_for(runner, timeout=2.0)
        finally:
            release.set()
            if not runner.done():
                runner.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await runner
        await _wait_acked(broker, "q1", 2)
