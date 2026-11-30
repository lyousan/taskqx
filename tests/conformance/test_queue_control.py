"""Cross-backend contract tests for queue pause/resume and max_queue_size backpressure."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    BrokerClosedError,
    BrokerEvent,
    ConsumerOptions,
    FinishOutcome,
    Middleware,
    QueueConfig,
    QueueFullError,
    QueueStats,
    RedisBroker,
    SQLiteBroker,
    SubmitDecision,
    SubmitRequest,
    TaskBroker,
    TaskMessage,
    TaskqxError,
    TaskqxEvent,
    ValidationError,
)
from taskqx.broker.redis_calls import redis_cluster_slot
from taskqx.types import utc_now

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
                else tmp_path / f"queue-control-{db_counter}.db"
            )
            instance: Broker = SQLiteBroker(db_path, **kwargs)
            created.append(instance)
            return instance
        redis_async = pytest.importorskip("redis.asyncio")
        namespace = str(
            ns_override if ns_override is not None else f"taskqx-qctl-{uuid4()}"
        )
        if namespace not in namespaces:
            namespaces.append(namespace)
        client = redis_async.Redis.from_url(
            "redis://127.0.0.1:6379/2", decode_responses=True
        )
        if backend == "redis-cluster":
            client = _CrossSlotEnforcingProxy(client)
            kwargs.setdefault("cluster_mode", True)
        instance = RedisBroker(client, namespace=namespace, **kwargs)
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
                    keys = [key async for key in cleanup.scan_iter(match=f"{ns}:*")]
                    if keys:
                        await cleanup.unlink(*keys)
            finally:
                await cleanup.aclose()


def test_queue_full_error_and_queue_config_max_queue_size_validation() -> None:
    assert issubclass(QueueFullError, TaskqxError)
    assert QueueConfig().max_queue_size is None
    assert QueueConfig(max_queue_size=1).max_queue_size == 1
    assert QueueConfig(max_queue_size=500).max_queue_size == 500

    for invalid in (0, -1, -100, True, False, "5", 1.5):
        with pytest.raises(ValidationError, match="max_queue_size"):
            QueueConfig(max_queue_size=invalid)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_max_queue_size_enforces_ready_plus_delayed_atomically(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker(
        queues={
            "jobs": QueueConfig(
                max_queue_size=2,
                default_dedup_ttl=timedelta(minutes=5),
            ),
            "unlimited": QueueConfig(),
        }
    ) as broker:
        first = await broker.submit(
            queue="jobs",
            payload={"n": 1},
            dedup_scope="s",
            dedup_key="k1",
        )
        assert first.accepted
        delayed = await broker.submit(
            queue="jobs",
            payload={"n": 2},
            delay=timedelta(seconds=30),
        )
        assert delayed.accepted

        # Full queue rejects new READY and DELAYED submissions without burning dedup keys.
        with pytest.raises(QueueFullError):
            await broker.submit(
                queue="jobs",
                payload={"n": 3},
                dedup_scope="s",
                dedup_key="k3",
            )
        with pytest.raises(QueueFullError):
            await broker.submit(
                queue="jobs",
                payload={"n": 4},
                delay=timedelta(seconds=10),
            )

        # Duplicate submissions still return DUPLICATE instead of QueueFullError.
        dup = await broker.submit(
            queue="jobs",
            payload={"n": 1},
            dedup_scope="s",
            dedup_key="k1",
        )
        assert not dup.accepted
        assert dup.decision is SubmitDecision.DUPLICATE
        assert dup.existing_message_id == first.message_id

        # Separate queue without max_queue_size remains unaffected.
        assert (await broker.submit(queue="unlimited", payload={"n": 1})).accepted

        # Claiming one READY message moves it to LEASED, freeing active backlog (READY+DELAYED=1).
        consumer = broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=30, poll_interval=0.01)
        )
        delivery = await consumer.__anext__()
        assert delivery.message.id == first.message_id
        await consumer.close()

        # Previously rejected dedup_key="k3" must succeed now because rejected attempt did not record dedup.
        third = await broker.submit(
            queue="jobs",
            payload={"n": 3},
            dedup_scope="s",
            dedup_key="k3",
        )
        assert third.accepted

        # Cancelling the delayed message frees another slot, and LEASED/ACKED/CANCELLED do not count.
        assert (await broker.cancel_message(delayed.message_id)).cancelled
        await delivery.ack()
        assert (await broker.submit(queue="jobs", payload={"n": 5})).accepted


@pytest.mark.asyncio
async def test_submit_many_max_queue_size_atomic_rollback_and_non_atomic_errors(
    make_broker: Callable[..., Broker],
) -> None:
    middleware = Middleware()
    events: list[BrokerEvent] = []
    middleware.add("event", events.append)

    async with make_broker(
        middleware=middleware,
        queues={
            "jobs": QueueConfig(
                max_queue_size=2,
                default_dedup_ttl=timedelta(minutes=5),
            ),
            "single": QueueConfig(
                max_queue_size=1,
                default_dedup_ttl=timedelta(minutes=5),
            ),
            "other": QueueConfig(),
        },
    ) as broker:
        # 1. atomic=True rolls back entire batch (including dedup records and counters) on overflow.
        with pytest.raises(QueueFullError):
            await broker.submit_many(
                [
                    SubmitRequest(
                        "jobs",
                        {"n": 1},
                        dedup_scope="s",
                        dedup_key="batch-k1",
                    ),
                    SubmitRequest(
                        "jobs",
                        {"n": 2},
                        delay=timedelta(seconds=30),
                    ),
                    SubmitRequest("jobs", {"n": 3}),
                ],
                atomic=True,
            )

        stats_after_rollback = await broker.inspect("jobs")
        assert (
            stats_after_rollback.ready,
            stats_after_rollback.delayed,
            stats_after_rollback.submitted_total,
        ) == (0, 0, 0)
        assert not [ev for ev in events if ev.name == "submitted"]

        # Intra-batch duplicate does not trigger false overflow on max_queue_size=1.
        dedup_batch = await broker.submit_many(
            [
                SubmitRequest(
                    "single", {"n": 1}, dedup_scope="s", dedup_key="same"
                ),
                SubmitRequest(
                    "single", {"n": 1}, dedup_scope="s", dedup_key="same"
                ),
            ],
            atomic=True,
        )
        assert [item.accepted for item in dedup_batch] == [True, False]
        assert dedup_batch[1].decision is SubmitDecision.DUPLICATE

        # Multi-queue atomic rollback for backends supporting cross_queue_atomic_batch.
        if broker.capabilities.cross_queue_atomic_batch:
            with pytest.raises(QueueFullError):
                await broker.submit_many(
                    [
                        SubmitRequest("other", {"n": 1}),
                        SubmitRequest("single", {"n": 2}),
                    ],
                    atomic=True,
                )
            assert (await broker.inspect("other")).ready == 0

        # 2. Seed "jobs" with 1 item (batch-k1 must still be unused after rollback).
        seeded = await broker.submit(
            queue="jobs",
            payload={"n": 1},
            dedup_scope="s",
            dedup_key="batch-k1",
        )
        assert seeded.accepted

        # 3. atomic=False commits fitting items, records per-item QueueFullError, and allows duplicates/other queues.
        non_atomic = await broker.submit_many(
            [
                SubmitRequest("jobs", {"n": 2}),
                SubmitRequest("jobs", {"n": 3}),
                SubmitRequest(
                    "jobs",
                    {"n": 1},
                    dedup_scope="s",
                    dedup_key="batch-k1",
                ),
                SubmitRequest("other", {"n": 4}),
            ],
            atomic=False,
        )
        assert len(non_atomic) == 4
        assert non_atomic[0].accepted is True and non_atomic[0].error is None
        assert (
            non_atomic[1].accepted is False
            and non_atomic[1].result is None
            and isinstance(non_atomic[1].error, QueueFullError)
        )
        assert (
            non_atomic[2].accepted is False
            and non_atomic[2].error is None
            and non_atomic[2].result is not None
            and non_atomic[2].result.decision is SubmitDecision.DUPLICATE
        )
        assert non_atomic[3].accepted is True and non_atomic[3].error is None
        assert (await broker.inspect("jobs")).ready == 2
        assert (await broker.inspect("other")).ready == 1


@pytest.mark.asyncio
async def test_persistent_pause_resume_and_queue_stats_across_instances(
    make_broker: Callable[..., Broker], tmp_path: Path
) -> None:
    # QueueStats keeps backwards-compatible paused=False default.
    compat_stats = QueueStats(
        "jobs", 0, 0, 0, 0, utc_now(), 0, 0, 0, 0, 0
    )
    assert compat_stats.paused is False

    shared_ns = f"taskqx-qctl-shared-{uuid4()}"
    shared_db = tmp_path / "shared-pause.db"
    broker1 = make_broker(database=shared_db, namespace=shared_ns)
    broker2 = make_broker(database=shared_db, namespace=shared_ns)
    async with broker1, broker2:
        typed_broker: TaskBroker = broker1
        assert await typed_broker.is_queue_paused("jobs") is False
        assert (await broker1.inspect("jobs")).paused is False
        assert (await broker1.observe_queue("jobs")).paused is False

        await broker1.submit(queue="jobs", payload={"n": 1})
        listed_initial = await broker1.list_queues()
        assert [(item.queue, item.paused) for item in listed_initial.items] == [
            ("jobs", False)
        ]

        await broker1.pause_queue("jobs")
        assert await broker1.is_queue_paused("jobs") is True
        assert await broker2.is_queue_paused("jobs") is True
        assert await broker2.admin.is_queue_paused("jobs") is True
        assert (await broker2.inspect("jobs")).paused is True
        assert (await broker2.observe_queue("jobs")).paused is True
        assert [
            (item.queue, item.paused) for item in (await broker2.list_queues()).items
        ] == [("jobs", True)]

        await broker2.admin.resume_queue("jobs")
        assert await broker1.is_queue_paused("jobs") is False
        assert (await broker1.inspect("jobs")).paused is False
        assert (await broker1.observe_queue("jobs")).paused is False

        await broker1.admin.pause_queue("jobs")
        assert await broker2.is_queue_paused("jobs") is True
        assert await broker1.admin.delete_queue("jobs") >= 1
        assert await broker2.is_queue_paused("jobs") is False
        assert (await broker2.inspect("jobs")).paused is False

        with pytest.raises(ValidationError):
            await broker1.pause_queue("bad name")
        with pytest.raises(ValidationError):
            await broker1.resume_queue("bad name")
        with pytest.raises(ValidationError):
            await broker1.is_queue_paused("bad name")

    with pytest.raises(BrokerClosedError):
        await broker1.pause_queue("jobs")
    with pytest.raises(BrokerClosedError):
        await broker1.resume_queue("jobs")
    with pytest.raises(BrokerClosedError):
        await broker1.is_queue_paused("jobs")


@pytest.mark.asyncio
async def test_paused_queue_blocks_new_claims_allows_inflight_and_emits_lifecycle_events(
    make_broker: Callable[..., Broker], tmp_path: Path
) -> None:
    class _Sink:
        def __init__(self) -> None:
            self.events: list[TaskqxEvent] = []

        async def emit(self, event: TaskqxEvent) -> None:
            self.events.append(event)

    middleware = Middleware()
    broker_events: list[BrokerEvent] = []
    middleware.add("event", broker_events.append)
    sink = _Sink()

    shared_ns = f"taskqx-qctl-flow-{uuid4()}"
    shared_db = tmp_path / "shared-flow.db"
    operator = make_broker(
        database=shared_db,
        namespace=shared_ns,
        middleware=middleware,
        event_sink=sink,
    )
    worker_broker = make_broker(database=shared_db, namespace=shared_ns)

    async with operator, worker_broker:
        expected_backend = "sqlite" if isinstance(operator, SQLiteBroker) else "redis"

        # Resuming an unpaused queue is a no-op and emits no event.
        await operator.resume_queue("jobs")

        # Seed three deliveries to hold in-flight across pause.
        s_ack = await operator.submit(queue="jobs", payload={"kind": "ack"})
        s_retry = await operator.submit(queue="jobs", payload={"kind": "retry"})
        s_reject = await operator.submit(queue="jobs", payload={"kind": "reject"})
        s_ready = await operator.submit(queue="jobs", payload={"kind": "ready"})

        consumer = worker_broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=30, poll_interval=0.005)
        )
        d_ack = await consumer.__anext__()
        d_retry = await consumer.__anext__()
        d_reject = await consumer.__anext__()
        assert {d_ack.message.id, d_retry.message.id, d_reject.message.id} == {
            s_ack.message_id,
            s_retry.message_id,
            s_reject.message_id,
        }
        await consumer.close()

        # Pause from operator; idempotent second pause emits no duplicate event.
        await operator.pause_queue("jobs")
        await operator.pause_queue("jobs")

        # Submissions still succeed while paused.
        s_while_paused = await operator.submit(
            queue="jobs", payload={"kind": "during-pause"}
        )
        batch_while_paused = await operator.submit_many(
            [SubmitRequest("jobs", {"kind": "batch-during-pause"})],
            atomic=True,
        )
        assert s_while_paused.accepted and batch_while_paused[0].accepted

        # Start a worker on the second instance; nothing new may be claimed while paused.
        handled: list[str] = []

        async def handler(message: TaskMessage) -> None:
            handled.append(message.id)

        worker = worker_broker.worker(
            "jobs",
            handler,
            concurrency=2,
            options=ConsumerOptions(lease_seconds=30, poll_interval=0.005),
        )
        await worker.start()
        try:
            await asyncio.sleep(0.06)
            assert handled == []

            # In-flight deliveries can extend lease, ack, retry, and reject while paused.
            await d_ack.extend_lease(seconds=45)
            assert await d_ack.ack() is FinishOutcome.ACKED
            assert (
                await d_retry.retry(reason="retry-while-paused")
                is FinishOutcome.RETRIED
            )
            assert (
                await d_reject.reject(reason="reject-while-paused")
                is FinishOutcome.DEAD_LETTERED
            )

            # Even retried message must stay unclaimed until resumed.
            await asyncio.sleep(0.05)
            assert handled == []
            paused_stats = await operator.inspect("jobs")
            assert paused_stats.paused is True
            assert paused_stats.leased == 0
            assert paused_stats.ready == 4
            assert paused_stats.dead_letters == 1

            # Resume from operator; idempotent second resume emits no duplicate event.
            await operator.resume_queue("jobs")
            await operator.resume_queue("jobs")

            expected_ids = {
                s_ready.message_id,
                s_retry.message_id,
                s_while_paused.message_id,
                batch_while_paused[0].message_id,
            }
            for _ in range(300):
                if set(handled) == expected_ids:
                    break
                await asyncio.sleep(0.005)
            assert set(handled) == expected_ids
        finally:
            await worker.close()

        paused_sink = [e for e in sink.events if e.event_name == "queue_paused"]
        resumed_sink = [e for e in sink.events if e.event_name == "queue_resumed"]
        assert len(paused_sink) == 1
        assert len(resumed_sink) == 1
        assert paused_sink[0].queue == "jobs"
        assert paused_sink[0].status == "paused"
        assert paused_sink[0].backend == expected_backend
        assert resumed_sink[0].queue == "jobs"
        assert resumed_sink[0].status == "active"
        assert resumed_sink[0].backend == expected_backend

        paused_broker_events = [e for e in broker_events if e.name == "queue_paused"]
        resumed_broker_events = [e for e in broker_events if e.name == "queue_resumed"]
        assert len(paused_broker_events) == 1
        assert len(resumed_broker_events) == 1
        assert paused_broker_events[0].queue == "jobs"
        assert resumed_broker_events[0].queue == "jobs"
        assert (await operator.check_consistency("jobs")).consistent is True


@pytest.mark.asyncio
async def test_sqlite_observe_queue_handles_missing_queue_controls_table(
    tmp_path: Path,
) -> None:
    import aiosqlite

    db_path = tmp_path / "legacy-no-controls.db"
    async with SQLiteBroker(db_path) as seeded:
        await seeded.submit(queue="jobs", payload={"ok": True})
    async with aiosqlite.connect(db_path) as conn:
        await conn.execute("DROP TABLE queue_controls")
        await conn.commit()

    observer = SQLiteBroker(db_path)
    try:
        stats = await observer.observe_queue("jobs")
        assert stats.ready == 1
        assert stats.paused is False
        listed = await observer.list_queues()
        assert [(item.queue, item.paused) for item in listed.items] == [("jobs", False)]
    finally:
        await observer.close()

