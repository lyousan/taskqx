"""Automatic terminal-message cleanup tests (config, SQLite, and Redis RTT/throttling)."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest

from taskqx import (
    AutoCleanupConfig,
    FinishOutcome,
    MessageStatus,
    QueueConfig,
    RedisBroker,
    SQLiteBroker,
    SubmitRequest,
    ValidationError,
)
from taskqx.broker.redis_scripts import CLEANUP_TERMINAL, FINISH
from taskqx.types import utc_now


class _MetricRecorder:
    def __init__(self) -> None:
        self.counts: list[tuple[str, int, dict[str, str]]] = []

    async def increment(self, name: str, value: int = 1, **labels: str) -> None:
        self.counts.append((name, value, labels))

    async def observe(self, name: str, value: float, **labels: str) -> None:
        pass


def test_auto_cleanup_config_defaults_and_validation() -> None:
    cfg = AutoCleanupConfig()
    assert cfg.enabled is True
    assert cfg.acked_ttl == timedelta(hours=1)
    assert cfg.expired_ttl is None
    assert cfg.dead_lettered_ttl is None
    assert cfg.cancelled_ttl is None
    assert cfg.batch_size == 100
    assert cfg.interval == timedelta(seconds=5)
    assert cfg.statuses == frozenset({MessageStatus.ACKED})
    assert cfg.ttl_for(MessageStatus.ACKED) == timedelta(hours=1)
    assert cfg.ttl_for(MessageStatus.CANCELLED) is None
    assert cfg.ttl_for(MessageStatus.READY) is None

    with_cancelled = AutoCleanupConfig(cancelled_ttl=timedelta(seconds=5))
    assert with_cancelled.ttl_for(MessageStatus.CANCELLED) == timedelta(seconds=5)
    assert with_cancelled.statuses == frozenset(
        {MessageStatus.ACKED, MessageStatus.CANCELLED}
    )

    disabled = AutoCleanupConfig(
        enabled=False,
        acked_ttl=timedelta(seconds=1),
        expired_ttl=timedelta(seconds=1),
        dead_lettered_ttl=timedelta(seconds=1),
        cancelled_ttl=timedelta(seconds=1),
    )
    assert disabled.statuses == frozenset()
    assert disabled.ttl_for(MessageStatus.ACKED) is None
    assert disabled.ttl_for(MessageStatus.CANCELLED) is None

    with pytest.raises(ValidationError):
        AutoCleanupConfig(enabled="yes")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        AutoCleanupConfig(acked_ttl=timedelta(seconds=-1))
    with pytest.raises(ValidationError):
        AutoCleanupConfig(expired_ttl=timedelta(seconds=-1))
    with pytest.raises(ValidationError):
        AutoCleanupConfig(dead_lettered_ttl=timedelta(seconds=-1))
    with pytest.raises(ValidationError):
        AutoCleanupConfig(cancelled_ttl=timedelta(seconds=-1))
    with pytest.raises(ValidationError):
        AutoCleanupConfig(batch_size=0)
    with pytest.raises(ValidationError):
        AutoCleanupConfig(batch_size=True)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        AutoCleanupConfig(interval=timedelta(0))
    with pytest.raises(ValidationError):
        QueueConfig(auto_cleanup="invalid")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_sqlite_default_two_stage_ack_cleanup_preserves_counters() -> None:
    now = [utc_now()]
    metrics = _MetricRecorder()
    async with SQLiteBroker(clock=lambda: now[0], metrics=metrics) as broker:
        submitted = await broker.submit(queue="jobs", payload={"task": 1})
        delivery = await broker.consumer("jobs").__anext__()
        assert await delivery.ack() is FinishOutcome.ACKED

        # Stage 1 (5 minutes): payload pruned, tombstone summary remains.
        now[0] += timedelta(minutes=5)
        assert await broker.maintain("jobs") == 1
        assert await broker.inspect_message(submitted.message_id) is None
        summaries = await broker.list_message_summaries("jobs")
        assert len(summaries.items) == 1
        assert summaries.items[0].payload_pruned is True

        # Before 1 hour: tombstone still exists.
        now[0] += timedelta(minutes=54)
        assert await broker.maintain("jobs") == 0
        assert len((await broker.list_message_summaries("jobs")).items) == 1

        # Stage 2 (1 hour): permanently deleted, counters intact.
        now[0] += timedelta(minutes=1)
        assert await broker.maintain("jobs") == 1
        assert len((await broker.list_message_summaries("jobs")).items) == 0
        assert (await broker.inspect("jobs")).acked_total == 1
        assert any(
            name == "cleaned_total" and value == 1 and labels["queue"] == "jobs"
            for name, value, labels in metrics.counts
        )


@pytest.mark.asyncio
async def test_sqlite_overdue_ack_deletes_once_without_double_counting() -> None:
    now = [utc_now()]
    async with SQLiteBroker(clock=lambda: now[0]) as broker:
        await broker.submit(queue="jobs", payload={"task": 1})
        assert await (await broker.consumer("jobs").__anext__()).ack() is FinishOutcome.ACKED

        # Jump past both 5-minute tombstone and 1-hour cleanup.
        now[0] += timedelta(hours=2)
        assert await broker.maintain("jobs") == 1
        assert len((await broker.list_message_summaries("jobs")).items) == 0


@pytest.mark.asyncio
async def test_sqlite_short_acked_ttl_skips_prune_stage() -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        clock=lambda: now[0],
        default_ack_tombstone_ttl=timedelta(minutes=5),
        auto_cleanup=AutoCleanupConfig(acked_ttl=timedelta(seconds=30)),
    ) as broker:
        submitted = await broker.submit(queue="jobs", payload={"task": 1})
        assert await (await broker.consumer("jobs").__anext__()).ack() is FinishOutcome.ACKED

        now[0] += timedelta(seconds=29)
        assert await broker.maintain("jobs") == 0
        assert await broker.inspect_message(submitted.message_id) is not None

        now[0] += timedelta(seconds=1)
        assert await broker.maintain("jobs") == 1
        assert len((await broker.list_message_summaries("jobs")).items) == 0


@pytest.mark.asyncio
async def test_sqlite_immediate_ack_cleanup_deletes_inside_ack() -> None:
    now = [utc_now()]
    metrics = _MetricRecorder()
    async with SQLiteBroker(
        clock=lambda: now[0],
        metrics=metrics,
        auto_cleanup=AutoCleanupConfig(acked_ttl=timedelta(0)),
    ) as broker:
        submitted = await broker.submit(queue="jobs", payload={"task": 1})
        delivery = await broker.consumer("jobs").__anext__()
        assert await delivery.ack() is FinishOutcome.ACKED

        assert await broker.inspect_message(submitted.message_id) is None
        assert len((await broker.list_message_summaries("jobs")).items) == 0
        assert (await broker.inspect("jobs")).acked_total == 1
        assert any(
            name == "cleaned_total" and value == 1 and labels["queue"] == "jobs"
            for name, value, labels in metrics.counts
        )


@pytest.mark.asyncio
async def test_sqlite_expired_and_dead_letter_cleanup_and_replay_protection() -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        clock=lambda: now[0],
        auto_cleanup=AutoCleanupConfig(
            acked_ttl=timedelta(hours=1),
            expired_ttl=timedelta(seconds=30),
            dead_lettered_ttl=timedelta(seconds=45),
        ),
    ) as broker:
        # Initial-expired submission and lease-expiry.
        exp_init = await broker.submit(
            queue="jobs",
            payload={"kind": "exp_init"},
            expires_at=now[0] - timedelta(seconds=1),
        )
        now[0] += timedelta(milliseconds=1)
        exp_replay = await broker.submit(
            queue="jobs",
            payload={"kind": "exp_replay"},
            expires_at=now[0] + timedelta(seconds=5),
        )
        now[0] += timedelta(milliseconds=1)
        dlq_del = await broker.submit(queue="jobs", payload={"kind": "dlq_del"})
        now[0] += timedelta(milliseconds=1)
        dlq_replay = await broker.submit(queue="jobs", payload={"kind": "dlq_replay"})

        d_exp = await broker.consumer("jobs").__anext__()
        assert d_exp.message.id == exp_replay.message_id
        d_dlq1 = await broker.consumer("jobs").__anext__()
        assert d_dlq1.message.id == dlq_del.message_id
        await d_dlq1.reject(reason="bad")
        d_dlq2 = await broker.consumer("jobs").__anext__()
        assert d_dlq2.message.id == dlq_replay.message_id
        await d_dlq2.reject(reason="bad")

        # Advance 5s so d_exp expires during finish/maintain.
        now[0] += timedelta(seconds=5)
        assert await d_exp.ack() is FinishOutcome.EXPIRED

        # Replay one expired and one DLQ message before their cleanup TTLs expire.
        await broker.admin.replay_expired(
            "jobs", exp_replay.message_id, expires_at=None
        )
        await broker.admin.replay_dead_letter("jobs", dlq_replay.message_id)

        # Advance past both expired_ttl (30s) and dead_lettered_ttl (45s).
        now[0] += timedelta(seconds=60)
        assert await broker.cleanup("jobs") == 2

        # Initial expired and non-replayed DLQ are removed cleanly.
        assert await broker.inspect_message(exp_init.message_id) is None
        assert await broker.inspect_message(dlq_del.message_id) is None
        assert (await broker.admin.list_expired("jobs")) == []
        assert (await broker.admin.list_dead_letters("jobs")) == []

        # Replayed messages survive and remain READY.
        assert await broker.inspect_message(exp_replay.message_id) is not None
        assert await broker.inspect_message(dlq_replay.message_id) is not None
        assert (await broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_sqlite_per_queue_override_and_disabled_cleanup() -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        clock=lambda: now[0],
        auto_cleanup=AutoCleanupConfig(acked_ttl=timedelta(seconds=10)),
        queues={
            "keep": QueueConfig(auto_cleanup=AutoCleanupConfig(enabled=False)),
            "fast": QueueConfig(
                auto_cleanup=AutoCleanupConfig(
                    acked_ttl=timedelta(seconds=5),
                    dead_lettered_ttl=timedelta(seconds=5),
                )
            ),
        },
    ) as broker:
        m_default = await broker.submit(queue="default", payload={})
        m_keep = await broker.submit(queue="keep", payload={})
        m_fast = await broker.submit(queue="fast", payload={})

        assert await (await broker.consumer("default").__anext__()).ack() is FinishOutcome.ACKED
        assert await (await broker.consumer("keep").__anext__()).ack() is FinishOutcome.ACKED
        await (await broker.consumer("fast").__anext__()).reject(reason="fail")

        now[0] += timedelta(seconds=6)
        assert await broker.cleanup() == 1
        assert await broker.inspect_message(m_fast.message_id) is None
        assert await broker.inspect_message(m_default.message_id) is not None
        assert await broker.inspect_message(m_keep.message_id) is not None

        now[0] += timedelta(seconds=10)
        assert await broker.cleanup() == 1
        assert await broker.inspect_message(m_default.message_id) is None
        assert await broker.inspect_message(m_keep.message_id) is not None


@pytest.mark.asyncio
async def test_sqlite_cleanup_respects_batch_size_and_limit() -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        clock=lambda: now[0],
        auto_cleanup=AutoCleanupConfig(
            acked_ttl=timedelta(seconds=10), batch_size=3
        ),
    ) as broker:
        await broker.submit_many(
            [SubmitRequest(queue="jobs", payload={"i": i}) for i in range(5)]
        )
        consumer = broker.consumer("jobs")
        for _ in range(5):
            assert await (await consumer.__anext__()).ack() is FinishOutcome.ACKED

        now[0] += timedelta(seconds=10)
        assert await broker.cleanup("jobs") == 3
        assert len((await broker.list_message_summaries("jobs")).items) == 2

        assert await broker.cleanup("jobs", limit=1) == 1
        assert len((await broker.list_message_summaries("jobs")).items) == 1

        assert await broker.cleanup("jobs") == 1
        assert len((await broker.list_message_summaries("jobs")).items) == 0

        with pytest.raises(ValidationError):
            await broker.cleanup("jobs", limit=0)


@pytest.mark.asyncio
async def test_sqlite_inline_claim_throttling_cleans_without_scheduler() -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        clock=lambda: now[0],
        auto_cleanup=AutoCleanupConfig(
            acked_ttl=timedelta(seconds=1),
            interval=timedelta(milliseconds=25),
        ),
    ) as broker:
        m1 = await broker.submit(queue="jobs", payload={"i": 1})
        assert await (await broker.consumer("jobs").__anext__()).ack() is FinishOutcome.ACKED

        # Advance logical clock past acked_ttl and wait past interval -> inline claim cleans m1.
        await asyncio.sleep(0.03)
        now[0] += timedelta(seconds=2)
        m2 = await broker.submit(queue="jobs", payload={"i": 2})
        d2 = await broker.consumer("jobs").__anext__()
        assert d2.message.id == m2.message_id
        assert len((await broker.list_message_summaries("jobs", status=MessageStatus.ACKED)).items) == 0
        assert await d2.ack() is FinishOutcome.ACKED

        # Within interval: inline claim skips cleanup pass.
        now[0] += timedelta(seconds=2)
        m3 = await broker.submit(queue="jobs", payload={"i": 3})
        d3 = await broker.consumer("jobs").__anext__()
        assert d3.message.id == m3.message_id
        assert len((await broker.list_message_summaries("jobs", status=MessageStatus.ACKED)).items) == 1
        await d3.ack()

        # After interval elapses: inline claim cleans both m2 and m3.
        await asyncio.sleep(0.03)
        now[0] += timedelta(seconds=2)
        m4 = await broker.submit(queue="jobs", payload={"i": 4})
        d4 = await broker.consumer("jobs").__anext__()
        assert d4.message.id == m4.message_id
        assert m1.message_id != m4.message_id
        assert len((await broker.list_message_summaries("jobs", status=MessageStatus.ACKED)).items) == 0


class _SpyRedis:
    """In-memory spy verifying Redis EVAL counts, batching, and non-blocking scheduling."""

    def __init__(self) -> None:
        self.eval_calls: list[tuple[str, int, tuple[object, ...]]] = []
        self.zrange_calls: list[tuple[str, Any, Any, Any, Any]] = []
        self.due_ids: dict[str, list[str]] = {}
        self.closed = False

    async def ping(self) -> bool:
        return True

    async def setnx(self, key: str, value: str) -> int:
        return 1

    async def time(self) -> tuple[int, int]:
        return (1_700_000_000, 0)

    async def xgroup_create(self, *args: Any, **kwargs: Any) -> None:
        return None

    async def sadd(self, *args: Any) -> int:
        return 1

    async def xautoclaim(self, *args: Any, **kwargs: Any) -> tuple[str, list[Any], list[Any]]:
        return ("0-0", [], [])

    async def xreadgroup(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []

    async def zrangebyscore(
        self,
        key: str,
        min_score: Any,
        max_score: Any,
        start: int | None = None,
        num: int | None = None,
    ) -> list[str]:
        self.zrange_calls.append((key, min_score, max_score, start, num))
        items = self.due_ids.get(key, [])
        if start is not None and num is not None:
            return items[start : start + num]
        return list(items)

    async def eval(self, script: str, numkeys: int, *items: object) -> Any:
        self.eval_calls.append((script, numkeys, items))
        if script == CLEANUP_TERMINAL:
            ids = list(items[numkeys + 2 :])
            key = str(items[0])
            existing = self.due_ids.get(key, [])
            self.due_ids[key] = [x for x in existing if x not in ids]
            return len(ids)
        if script == FINISH:
            return 4
        return 0

    async def aclose(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_redis_batched_cleanup_uses_single_eval_and_respects_throttling() -> None:
    spy = _SpyRedis()
    metrics = _MetricRecorder()
    broker = RedisBroker(
        spy,
        namespace="spy",
        metrics=metrics,
        auto_cleanup=AutoCleanupConfig(
            acked_ttl=timedelta(seconds=10),
            batch_size=50,
            interval=timedelta(seconds=60),
        ),
    )
    zset_key = broker._queue_key("jobs", "cleanup:acked")
    spy.due_ids[zset_key] = [f"msg-{i}" for i in range(50)]

    cleaned = await broker.cleanup("jobs")
    assert cleaned == 50
    cleanup_evals = [call for call in spy.eval_calls if call[0] == CLEANUP_TERMINAL]
    assert len(cleanup_evals) == 1
    assert len(cleanup_evals[0][2]) == cleanup_evals[0][1] + 2 + 50
    assert any(
        name == "cleaned_total" and value == 50 and labels["queue"] == "jobs"
        for name, value, labels in metrics.counts
    )
    await broker.close()
    assert spy.closed is True


@pytest.mark.asyncio
async def test_redis_immediate_ack_deletes_in_finish_eval_with_zero_extra_evals() -> None:
    spy = _SpyRedis()
    metrics = _MetricRecorder()
    broker = RedisBroker(
        spy,
        namespace="spy-imm",
        metrics=metrics,
        auto_cleanup=AutoCleanupConfig(acked_ttl=timedelta(0)),
    )
    from taskqx.broker.redis_components import RedisDelivery
    from taskqx.types import TaskMessage

    delivery = RedisDelivery(
        broker,
        TaskMessage(id="m1", queue="jobs", payload={}),
        "d1",
        "t1",
        "c1",
        1,
        utc_now(),
        utc_now() + timedelta(seconds=30),
    )
    outcome = await delivery.ack()
    assert outcome is FinishOutcome.ACKED
    finish_evals = [call for call in spy.eval_calls if call[0] == FINISH]
    assert len(finish_evals) == 1
    assert finish_evals[0][2][finish_evals[0][1] + 11] == "0.0"
    assert any(
        name == "cleaned_total" and value == 1 and labels["queue"] == "jobs"
        for name, value, labels in metrics.counts
    )
    # Second claim within interval must not schedule another background task.
    assert await broker._claim("jobs", "c1", 30.0) is None
    assert broker._maintenance.maybe_schedule_background_cleanup("jobs") is False
    await broker.close()
    assert broker._maintenance._cleanup_tasks == {}


@pytest.mark.asyncio
async def test_sqlite_cancelled_cleanup_and_immediate_zero_ttl() -> None:
    now = [utc_now()]
    metrics = _MetricRecorder()
    async with SQLiteBroker(
        clock=lambda: now[0],
        metrics=metrics,
        auto_cleanup=AutoCleanupConfig(cancelled_ttl=timedelta(seconds=20)),
        queues={
            "imm": QueueConfig(
                auto_cleanup=AutoCleanupConfig(cancelled_ttl=timedelta(0))
            )
        },
    ) as broker:
        sub = await broker.submit(queue="jobs", payload={"kind": "delayed_clean"})
        assert (await broker.cancel_message(sub.message_id, reason="stop")).cancelled
        now[0] += timedelta(seconds=19)
        assert await broker.cleanup("jobs") == 0
        assert await broker.inspect_message(sub.message_id) is not None

        now[0] += timedelta(seconds=1)
        assert await broker.cleanup("jobs") == 1
        assert await broker.inspect_message(sub.message_id) is None
        assert len((await broker.list_message_summaries("jobs")).items) == 0
        assert (await broker.check_consistency("jobs")).consistent

        imm = await broker.submit(queue="imm", payload={"kind": "zero_ttl"})
        assert (await broker.cancel_message(imm.message_id)).cancelled
        assert (await broker.check_consistency("imm")).consistent
        assert await broker.cleanup("imm") == 1
        assert len((await broker.list_message_summaries("imm")).items) == 0
        assert (await broker.check_consistency("imm")).consistent
        assert any(
            name == "cleaned_total" and value == 1 and labels["queue"] == "imm"
            for name, value, labels in metrics.counts
        )


@pytest.mark.redis
@pytest.mark.asyncio
async def test_redis_cancelled_cleanup_and_delete_queue() -> None:
    from uuid import uuid4

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cancel-cleanup-{uuid4()}"
    broker = RedisBroker.from_url(
        namespace=namespace,
        auto_cleanup=AutoCleanupConfig(cancelled_ttl=timedelta(milliseconds=40)),
    )
    await broker.start()
    try:
        sub = await broker.submit(queue="jobs", payload={"k": "v"})
        assert (await broker.cancel_message(sub.message_id, reason="bye")).cancelled
        assert (
            await broker._redis.zcard(
                broker._queue_key("jobs", "cleanup:cancelled")
            )
            == 1
        )
        assert (await broker.check_consistency("jobs")).consistent

        await asyncio.sleep(0.06)
        assert await broker.cleanup("jobs") == 1
        assert await broker.inspect_message(sub.message_id) is None
        assert len((await broker.list_message_summaries("jobs")).items) == 0
        assert (
            await broker._redis.zcard(
                broker._queue_key("jobs", "cleanup:cancelled")
            )
            == 0
        )
        assert (
            await broker._redis.hexists(
                broker._message_index_key(), sub.message_id
            )
            == 0
        )
        assert (await broker.check_consistency("jobs")).consistent

        queued = await broker.submit(queue="jobs", payload={"k": "v2"})
        assert (await broker.cancel_message(queued.message_id)).cancelled
        assert await broker.admin.delete_queue("jobs") == 1
        assert (
            await broker._redis.exists(
                broker._queue_key("jobs", "cleanup:cancelled")
            )
            == 0
        )
    finally:
        keys = [key async for key in broker._redis.scan_iter(match=f"{namespace}:*")]
        if keys:
            await broker._redis.unlink(*keys)
        await broker.close()


@pytest.mark.asyncio
async def test_sqlite_scheduler_cleans_cancelled_messages_with_cancelled_ttl() -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        clock=lambda: now[0],
        auto_cleanup=AutoCleanupConfig(cancelled_ttl=timedelta(seconds=10)),
    ) as broker:
        sub = await broker.submit(queue="jobs", payload={"s": 1})
        assert (await broker.cancel_message(sub.message_id)).cancelled
        scheduler = broker.scheduler()
        assert await scheduler.tick() == 0
        now[0] += timedelta(seconds=10)
        assert await scheduler.tick() == 1
        assert len((await broker.list_message_summaries("jobs")).items) == 0
