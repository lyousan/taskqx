"""Cross-backend contract tests for priority queues (SQLite and Redis)."""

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
    MessageStatus,
    QueueConfig,
    RedisBroker,
    SQLiteBroker,
    SubmitRequest,
    TaskDelivery,
    TaskMessage,
    ValidationError,
)
from taskqx.broker.redis_calls import redis_cluster_slot
from taskqx.submission.base import PreparedSubmission
from taskqx.types import utc_now

Broker = SQLiteBroker | RedisBroker


async def _next_delivery(consumer: Any) -> TaskDelivery:
    delivery: TaskDelivery = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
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
                else tmp_path / f"priority-{db_counter}.db"
            )
            instance: Broker = SQLiteBroker(db_path, **kwargs)
            created.append(instance)
            return instance
        redis_async = pytest.importorskip("redis.asyncio")
        namespace = str(
            ns_override if ns_override is not None else f"taskqx-prio-{uuid4()}"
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
async def test_priority_api_validation_clone_and_capabilities(
    make_broker: Callable[..., Broker],
) -> None:
    default_msg = TaskMessage(id="m0", queue="jobs", payload={})
    assert default_msg.priority == 0
    default_req = SubmitRequest(queue="jobs", payload={})
    assert default_req.priority == 0
    default_prep = PreparedSubmission(
        "m0", "jobs", b"{}", "ready", utc_now(), None, None, None, None, 3, "json", "1"
    )
    assert default_prep.priority == 0

    for invalid in (True, False, 1.5, "10", None):
        with pytest.raises(ValidationError, match="priority"):
            TaskMessage(id="bad", queue="jobs", payload={}, priority=invalid)  # type: ignore[arg-type]
        with pytest.raises(ValidationError, match="priority"):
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
                priority=invalid,  # type: ignore[arg-type]
            )

    high_msg = TaskMessage(id="m1", queue="jobs", payload={"ok": 1}, priority=7)
    cloned_same = high_msg.clone()
    assert cloned_same.priority == 7
    cloned_override = high_msg.clone(priority=-3)
    assert cloned_override.priority == -3

    async with make_broker() as broker:
        assert broker.capabilities.priority is True

        for invalid in (True, False, 1.5, "10", None):
            with pytest.raises(ValidationError, match="priority"):
                await broker.submit(queue="jobs", payload={}, priority=invalid)  # type: ignore[arg-type]
            with pytest.raises(ValidationError, match="priority"):
                await broker.submit(
                    SubmitRequest(queue="jobs", payload={}, priority=invalid)  # type: ignore[arg-type]
                )
            with pytest.raises(ValidationError, match="priority"):
                await broker.submit_from(high_msg, priority=invalid)

        with pytest.raises(ValidationError, match="混用"):
            await broker.submit(SubmitRequest(queue="jobs", payload={}), priority=0)

        batch_non_atomic = await broker.submit_many(
            [
                SubmitRequest(queue="jobs", payload={"n": 1}, priority=5),
                SubmitRequest(queue="jobs", payload={"n": 2}, priority=True),  # type: ignore[arg-type]
            ],
            atomic=False,
        )
        assert batch_non_atomic[0].accepted is True
        assert isinstance(batch_non_atomic[1].error, ValidationError)

        res = await broker.submit(queue="jobs", payload={"n": 3}, priority=-2)
        inspected = await broker.inspect_message(res.message_id)
        assert inspected is not None and inspected.priority == -2

        cloned_sub = await broker.submit(high_msg.clone())
        inspected_clone = await broker.inspect_message(cloned_sub.message_id)
        assert inspected_clone is not None and inspected_clone.priority == 7
        override_sub = await broker.submit_from(high_msg, priority=12)
        inspected_override = await broker.inspect_message(override_sub.message_id)
        assert inspected_override is not None and inspected_override.priority == 12

        # Clean up by draining deliveries.
        consumer = broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=10, poll_interval=0.005)
        )
        for _ in range(4):
            delivery = await consumer.__anext__()
            await delivery.ack()
        await consumer.close()


@pytest.mark.asyncio
async def test_priority_dequeues_highest_first_and_preserves_fifo_and_zero_compat(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker() as broker:
        entries: list[tuple[str, int | None]] = [
            ("neg-10", -10),
            ("zero-a", None),  # omitted -> backwards-compatible default priority=0
            ("pos-5a", 5),
            ("pos-100", 100),
            ("neg-1", -1),
            ("pos-5b", 5),
            ("zero-b", 0),
        ]
        for tag, prio in entries:
            if prio is None:
                await broker.submit(queue="jobs", payload={"tag": tag})
            else:
                await broker.submit(queue="jobs", payload={"tag": tag}, priority=prio)
            # Ensure monotonic timestamps across SQLite and Redis clocks for equal-priority ties.
            await asyncio.sleep(0.002)

        consumer = broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=10, poll_interval=0.005)
        )
        observed: list[tuple[str, int]] = []
        try:
            for _ in entries:
                delivery = await _next_delivery(consumer)
                observed.append((delivery.message.payload["tag"], delivery.message.priority))
                assert await delivery.ack() is FinishOutcome.ACKED
        finally:
            await consumer.close()

        assert observed == [
            ("pos-100", 100),
            ("pos-5a", 5),
            ("pos-5b", 5),
            ("zero-a", 0),
            ("zero-b", 0),
            ("neg-1", -1),
            ("neg-10", -10),
        ]
        assert (await broker.check_consistency("jobs")).consistent
        if isinstance(broker, RedisBroker):
            pending = await broker._redis.xpending(
                broker._queue_key("jobs", "stream"), broker._group_name()
            )
            assert int(pending["pending"]) == 0
            assert await broker._redis.zcard(broker._queue_key("jobs", "priority")) == 0
            assert await broker._redis.xlen(broker._queue_key("jobs", "stream")) == 0


@pytest.mark.asyncio
async def test_priority_concurrent_workers_and_batch_submit_preserve_order_and_invariants(
    make_broker: Callable[..., Broker], tmp_path: Path
) -> None:
    shared_db = tmp_path / "shared-priority-workers.db"
    shared_ns = f"taskqx-prio-conc-{uuid4()}"
    async with (
        make_broker(database=shared_db, namespace=shared_ns) as broker1,
        make_broker(database=shared_db, namespace=shared_ns) as broker2,
    ):
        # Single-slot concurrency worker processes low->high out-of-order batch strictly by priority.
        await broker1.pause_queue("serial")
        await broker1.submit_many(
            [
                SubmitRequest(queue="serial", payload={"id": "low-1"}, priority=-5),
                SubmitRequest(queue="serial", payload={"id": "mid-1"}, priority=2),
                SubmitRequest(queue="serial", payload={"id": "high-1"}, priority=20),
                SubmitRequest(queue="serial", payload={"id": "high-2"}, priority=20),
                SubmitRequest(queue="serial", payload={"id": "mid-2"}, priority=2),
            ]
        )

        # Even while queued out-of-order (and after partial out-of-order claim), invariants hold.
        serial_order: list[str] = []
        serial_done = asyncio.Event()

        async def serial_handler(msg: TaskMessage) -> None:
            serial_order.append(msg.payload["id"])
            if len(serial_order) == 5:
                serial_done.set()

        worker_serial = broker1.worker(
            "serial",
            serial_handler,
            concurrency=1,
            options=ConsumerOptions(lease_seconds=5, poll_interval=0.005),
        )
        await worker_serial.start()
        try:
            await broker1.resume_queue("serial")
            await asyncio.wait_for(serial_done.wait(), timeout=3.0)
        finally:
            await asyncio.wait_for(worker_serial.close(), timeout=2.0)

        assert serial_order[0:2] == ["high-1", "high-2"] or set(serial_order[0:2]) == {
            "high-1",
            "high-2",
        }
        assert set(serial_order[2:4]) == {"mid-1", "mid-2"}
        assert serial_order[4] == "low-1"
        if isinstance(broker1, RedisBroker):
            # In Redis, priority_seq guarantees strict FIFO even inside an atomic batch.
            assert serial_order == ["high-1", "high-2", "mid-1", "mid-2", "low-1"]
        assert (await broker1.check_consistency("serial")).consistent

        # Competing multi-broker concurrency=3 draining 18 mixed-priority tasks -> no duplicates, clean PEL.
        await broker1.pause_queue("pool")
        requests = [
            SubmitRequest(queue="pool", payload={"i": i}, priority=(i % 6) - 2)
            for i in range(18)
        ]
        await broker1.submit_many(requests)

        processed: list[tuple[int, int]] = []
        pool_done = asyncio.Event()

        async def pool_handler(msg: TaskMessage) -> None:
            processed.append((msg.payload["i"], msg.priority))
            if len(processed) == len(requests):
                pool_done.set()

        w1 = broker1.worker(
            "pool",
            pool_handler,
            concurrency=3,
            options=ConsumerOptions(lease_seconds=5, poll_interval=0.005),
        )
        w2 = broker2.worker(
            "pool",
            pool_handler,
            concurrency=3,
            options=ConsumerOptions(lease_seconds=5, poll_interval=0.005),
        )
        await w1.start()
        await w2.start()
        try:
            await broker1.resume_queue("pool")
            await asyncio.wait_for(pool_done.wait(), timeout=5.0)
        finally:
            await asyncio.wait_for(w1.close(), timeout=2.0)
            await asyncio.wait_for(w2.close(), timeout=2.0)

        assert sorted(i for i, _ in processed) == list(range(18))
        # The very first wave claimed must include the highest priority tier (3).
        assert processed[0][1] == 3
        assert (await broker1.check_consistency("pool")).consistent
        if isinstance(broker1, RedisBroker):
            pending = await broker1._redis.xpending(
                broker1._queue_key("pool", "stream"), broker1._group_name()
            )
            assert int(pending["pending"]) == 0
            assert await broker1._redis.zcard(broker1._queue_key("pool", "priority")) == 0
            assert await broker1._redis.xlen(broker1._queue_key("pool", "stream")) == 0


@pytest.mark.asyncio
async def test_priority_preserved_across_delayed_retry_reclaim_replay_and_cancel(
    make_broker: Callable[..., Broker],
) -> None:
    async with make_broker(
        queues={"capped": QueueConfig(max_queue_size=2)},
    ) as broker:
        # 1. Delayed -> due preserves priority (even when delayed low submitted earlier).
        await broker.submit(
            queue="delayed-q",
            payload={"tag": "delayed-low"},
            delay=timedelta(milliseconds=20),
            priority=1,
        )
        await broker.submit(
            queue="delayed-q",
            payload={"tag": "delayed-high"},
            delay=timedelta(milliseconds=20),
            priority=10,
        )
        await asyncio.sleep(0.05)
        await broker.maintain("delayed-q")
        c_delay = broker.consumer(
            "delayed-q", options=ConsumerOptions(lease_seconds=5, poll_interval=0.005)
        )
        d1 = await _next_delivery(c_delay)
        d2 = await _next_delivery(c_delay)
        assert (d1.message.payload["tag"], d1.message.priority) == ("delayed-high", 10)
        assert (d2.message.payload["tag"], d2.message.priority) == ("delayed-low", 1)
        await d1.ack()
        await d2.ack()
        await c_delay.close()

        # 2. Immediate retry and delayed retry preserve priority ahead of lower-priority work.
        await broker.submit(
            queue="retry-q", payload={"tag": "retry-high"}, priority=8, max_attempts=3
        )
        c_retry = broker.consumer(
            "retry-q", options=ConsumerOptions(lease_seconds=5, poll_interval=0.005)
        )
        first = await _next_delivery(c_retry)
        assert first.message.priority == 8
        await first.retry(reason="transient")
        await broker.submit(queue="retry-q", payload={"tag": "ready-low"}, priority=1)
        second = await _next_delivery(c_retry)
        assert (second.message.payload["tag"], second.message.priority) == (
            "retry-high",
            8,
        )
        await second.retry(delay=timedelta(milliseconds=20), reason="delayed_retry")
        await asyncio.sleep(0.04)
        await broker.maintain("retry-q")
        third = await _next_delivery(c_retry)
        fourth = await _next_delivery(c_retry)
        assert (third.message.payload["tag"], third.message.priority) == (
            "retry-high",
            8,
        )
        assert (fourth.message.payload["tag"], fourth.message.priority) == (
            "ready-low",
            1,
        )
        await third.ack()
        await fourth.ack()
        await c_retry.close()

        # 3. Lease timeout reclaim preserves priority.
        await broker.submit(
            queue="reclaim-q", payload={"tag": "reclaim-high"}, priority=9, max_attempts=3
        )
        c_reclaim = broker.consumer(
            "reclaim-q", options=ConsumerOptions(lease_seconds=0.05, poll_interval=0.005)
        )
        timed_out = await _next_delivery(c_reclaim)
        assert timed_out.message.priority == 9
        await asyncio.sleep(0.08)
        await broker.maintain("reclaim-q")
        await broker.submit(queue="reclaim-q", payload={"tag": "new-low"}, priority=2)
        reclaimed = await _next_delivery(c_reclaim)
        new_low = await _next_delivery(c_reclaim)
        assert (reclaimed.message.payload["tag"], reclaimed.message.priority) == (
            "reclaim-high",
            9,
        )
        assert (new_low.message.payload["tag"], new_low.message.priority) == ("new-low", 2)
        await reclaimed.ack()
        await new_low.ack()
        await c_reclaim.close()

        # 4. Dead-letter & expired replay preserve priority.
        dlq_res = await broker.submit(
            queue="replay-q", payload={"tag": "dlq-high"}, priority=15
        )
        c_replay = broker.consumer(
            "replay-q", options=ConsumerOptions(lease_seconds=5, poll_interval=0.005)
        )
        to_reject = await _next_delivery(c_replay)
        await to_reject.reject(reason="boom")
        exp_res = await broker.submit(
            queue="replay-q",
            payload={"tag": "exp-mid"},
            priority=7,
            expires_at=utc_now() + timedelta(milliseconds=25),
        )
        await asyncio.sleep(0.05)
        await broker.maintain("replay-q")

        await broker.admin.replay_dead_letter("replay-q", dlq_res.message_id)
        await broker.admin.replay_expired(
            "replay-q", exp_res.message_id, expires_at=utc_now() + timedelta(seconds=30)
        )
        await broker.submit(queue="replay-q", payload={"tag": "fresh-low"}, priority=1)

        r1 = await _next_delivery(c_replay)
        r2 = await _next_delivery(c_replay)
        r3 = await _next_delivery(c_replay)
        assert [(r1.message.priority, r2.message.priority, r3.message.priority)] == [
            (15, 7, 1)
        ]
        await r1.ack()
        await r2.ack()
        await r3.ack()
        await c_replay.close()

        # 5. Cancel removes high-priority item cleanly without disturbing lower priority.
        high_cancel = await broker.submit(
            queue="cancel-q", payload={"tag": "cancel-me"}, priority=99
        )
        await broker.submit(queue="cancel-q", payload={"tag": "stay"}, priority=1)
        cancel_res = await broker.cancel_message(
            high_cancel.message_id, reason="stop"
        )
        assert cancel_res.cancelled and cancel_res.status is MessageStatus.CANCELLED
        c_cancel = broker.consumer(
            "cancel-q", options=ConsumerOptions(lease_seconds=5, poll_interval=0.005)
        )
        kept = await _next_delivery(c_cancel)
        assert kept.message.payload["tag"] == "stay"
        await kept.ack()
        await c_cancel.close()

        # 6. max_queue_size and consistency checks across all touched queues.
        await broker.submit(queue="capped", payload={"i": 1}, priority=1)
        await broker.submit(queue="capped", payload={"i": 2}, priority=10)
        from taskqx import QueueFullError

        with pytest.raises(QueueFullError):
            await broker.submit(queue="capped", payload={"i": 3}, priority=20)
        c_capped = broker.consumer(
            "capped", options=ConsumerOptions(lease_seconds=5, poll_interval=0.005)
        )
        top = await _next_delivery(c_capped)
        low = await _next_delivery(c_capped)
        assert (top.message.payload["i"], low.message.payload["i"]) == (2, 1)
        await top.ack()
        await low.ack()
        await c_capped.close()

        for q in ("delayed-q", "retry-q", "reclaim-q", "replay-q", "cancel-q", "capped"):
            assert (await broker.check_consistency(q)).consistent
