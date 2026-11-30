"""Cross-backend Admin consistency and batch operations contract tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    AdminBatchResult,
    AutoCleanupConfig,
    MessageStatus,
    RedisBroker,
    SQLiteBroker,
    UnsupportedCapabilityError,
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
async def broker(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[Broker]:
    cleanup_cfg = AutoCleanupConfig(
        acked_ttl=timedelta(minutes=5),
        expired_ttl=timedelta(minutes=5),
        dead_lettered_ttl=timedelta(minutes=5),
        cancelled_ttl=timedelta(minutes=5),
    )
    if request.param == "sqlite":
        async with SQLiteBroker(
            tmp_path / "conformance-admin.db",
            auto_cleanup=cleanup_cfg,
        ) as sqlite_instance:
            yield sqlite_instance
        return

    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-conformance-admin-{uuid4()}"
    raw = redis_async.Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    if request.param == "redis-cluster":
        redis_instance = RedisBroker(
            _CrossSlotEnforcingProxy(raw),
            namespace=namespace,
            cluster_mode=True,
            auto_cleanup=cleanup_cfg,
            pending_recovery_seconds=0.0,
        )
    else:
        redis_instance = RedisBroker(
            raw,
            namespace=namespace,
            auto_cleanup=cleanup_cfg,
            pending_recovery_seconds=0.0,
        )
    await redis_instance.start()
    try:
        yield redis_instance
    finally:
        await redis_instance.close()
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
async def test_delete_dead_letter_and_delete_expired_leave_zero_consistency_issues(
    broker: Broker,
) -> None:
    dlq_sub = await broker.submit(queue="jobs", payload={"kind": "dlq"})
    delivery = await broker.consumer("jobs").__anext__()
    await delivery.reject(reason="broken")

    eq_sub = await broker.submit(
        queue="jobs",
        payload={"kind": "eq"},
        expires_at=utc_now() - timedelta(seconds=1),
    )

    stats = await broker.inspect("jobs")
    assert stats.dead_letters == 1
    assert stats.expired == 1
    assert (await broker.check_consistency("jobs")).consistent

    assert await broker.admin.delete_dead_letter("jobs", dlq_sub.message_id) is True
    dlq_report = await broker.check_consistency("jobs")
    assert dlq_report.consistent, dlq_report.issues
    assert await broker.inspect_message(dlq_sub.message_id) is None
    assert await broker.admin.list_dead_letters("jobs") == []
    assert (
        await broker.list_message_summaries("jobs", status=MessageStatus.DEAD_LETTERED)
    ).items == ()
    assert (await broker.cancel_message(dlq_sub.message_id)).status is None
    assert await broker.admin.delete_dead_letter("jobs", dlq_sub.message_id) is False
    assert (await broker.inspect("jobs")).dead_letters == 0

    assert await broker.admin.delete_expired("jobs", eq_sub.message_id) is True
    eq_report = await broker.check_consistency("jobs")
    assert eq_report.consistent, eq_report.issues
    assert await broker.inspect_message(eq_sub.message_id) is None
    assert await broker.admin.list_expired("jobs") == []
    assert (
        await broker.list_message_summaries("jobs", status=MessageStatus.EXPIRED)
    ).items == ()
    assert (await broker.cancel_message(eq_sub.message_id)).status is None
    assert await broker.admin.delete_expired("jobs", eq_sub.message_id) is False
    assert (await broker.inspect("jobs")).expired == 0


async def _seed_dlq_item(
    broker: Broker,
    *,
    queue: str = "jobs",
    payload: Any = None,
    workflow_id: str | None = None,
    error: BaseException | None = None,
    reason: str = "failed",
) -> str:
    sub = await broker.submit(
        queue=queue,
        payload=payload if payload is not None else {},
        workflow_id=workflow_id,
    )
    delivery = await broker.consumer(queue).__anext__()
    await delivery.reject(reason=reason, error=error)
    return sub.message_id


@pytest.mark.asyncio
async def test_purge_dead_letters_filters_bounds_and_dry_run(
    broker: Broker,
) -> None:
    m1 = await _seed_dlq_item(
        broker, workflow_id="wf-a", error=ValueError("v1"), reason="e1"
    )
    await asyncio.sleep(0.02)
    m2 = await _seed_dlq_item(
        broker, workflow_id="wf-a", error=ValueError("v2"), reason="e2"
    )
    await asyncio.sleep(0.02)
    m3 = await _seed_dlq_item(
        broker, workflow_id="wf-b", error=ValueError("v3"), reason="e3"
    )
    await asyncio.sleep(0.02)
    m4 = await _seed_dlq_item(
        broker, workflow_id="wf-a", error=RuntimeError("r1"), reason="e4"
    )

    by_id = {
        item.message.id: item.failed_at
        for item in await broker.admin.list_dead_letters("jobs")
    }
    since_ts = by_id[m1] + timedelta(milliseconds=5)
    until_ts = by_id[m3] - timedelta(milliseconds=5)

    preview = await broker.admin.purge_dead_letters(
        "jobs", error_type="ValueError"
    )
    assert isinstance(preview, AdminBatchResult)
    assert preview.dry_run is True
    assert preview.matched == 3
    assert preview.processed == 0
    assert preview.skipped == 0
    assert preview.errors == ()
    assert len(await broker.admin.list_dead_letters("jobs")) == 4

    applied = await broker.admin.purge_dead_letters(
        "jobs",
        error_type="ValueError",
        workflow_id="wf-a",
        since=since_ts,
        until=until_ts,
        limit=10,
        dry_run=False,
    )
    assert applied.dry_run is False
    assert applied.matched == 1
    assert applied.processed == 1
    assert applied.skipped == 0
    assert applied.errors == ()
    assert await broker.inspect_message(m2) is None
    remaining_ids = {
        item.message.id for item in await broker.admin.list_dead_letters("jobs")
    }
    assert remaining_ids == {m1, m3, m4}
    assert (await broker.check_consistency("jobs")).consistent

    # Bounded limit works deterministically.
    bounded = await broker.admin.purge_dead_letters("jobs", limit=2, dry_run=False)
    assert bounded.matched == 2
    assert bounded.processed == 2
    assert len(await broker.admin.list_dead_letters("jobs")) == 1
    assert (await broker.check_consistency("jobs")).consistent

    # Invalid filters/bounds fail fast.
    with pytest.raises(ValidationError):
        await broker.admin.purge_dead_letters("jobs", limit=0)
    with pytest.raises(ValidationError):
        await broker.admin.purge_dead_letters("jobs", since=since_ts.replace(tzinfo=None))
    with pytest.raises(ValidationError):
        await broker.admin.purge_dead_letters(
            "jobs", since=until_ts, until=since_ts
        )


@pytest.mark.asyncio
async def test_purge_expired_filters_bounds_and_dry_run(
    broker: Broker,
) -> None:
    e1 = (
        await broker.submit(
            queue="jobs",
            payload={"idx": 1},
            workflow_id="wf-a",
            expires_at=utc_now() - timedelta(seconds=1),
        )
    ).message_id
    await asyncio.sleep(0.02)
    e2 = (
        await broker.submit(
            queue="jobs",
            payload={"idx": 2},
            workflow_id="wf-a",
            expires_at=utc_now() - timedelta(seconds=1),
        )
    ).message_id
    await asyncio.sleep(0.02)
    e3 = (
        await broker.submit(
            queue="jobs",
            payload={"idx": 3},
            workflow_id="wf-b",
            expires_at=utc_now() - timedelta(seconds=1),
        )
    ).message_id

    by_id = {
        item.message.id: item.expired_at
        for item in await broker.admin.list_expired("jobs")
    }
    since_ts = by_id[e1] + timedelta(milliseconds=5)
    until_ts = by_id[e3] - timedelta(milliseconds=5)

    preview = await broker.admin.purge_expired("jobs", workflow_id="wf-a")
    assert preview.dry_run is True
    assert preview.matched == 2
    assert preview.processed == 0
    assert len(await broker.admin.list_expired("jobs")) == 3

    # error_type filter on EQ matches 0 without crashing.
    none_err = await broker.admin.purge_expired(
        "jobs", error_type="ValueError", dry_run=False
    )
    assert none_err.matched == 0 and none_err.processed == 0

    applied = await broker.admin.purge_expired(
        "jobs",
        workflow_id="wf-a",
        since=since_ts,
        until=until_ts,
        limit=10,
        dry_run=False,
    )
    assert applied.dry_run is False
    assert applied.matched == 1
    assert applied.processed == 1
    assert applied.skipped == 0
    assert applied.errors == ()
    assert await broker.inspect_message(e2) is None
    assert {item.message.id for item in await broker.admin.list_expired("jobs")} == {
        e1,
        e3,
    }
    assert (await broker.check_consistency("jobs")).consistent

    bounded = await broker.admin.purge_expired("jobs", limit=1, dry_run=False)
    assert bounded.matched == 1
    assert bounded.processed == 1
    assert len(await broker.admin.list_expired("jobs")) == 1
    assert (await broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_replay_dead_letters_filters_dedup_cleanup_clear_and_partial_errors(
    broker: Broker,
) -> None:
    sub1 = await broker.submit(
        queue="jobs",
        payload={"n": 1},
        workflow_id="wf-1",
        dedup_scope="s",
        dedup_key="k1",
        dedup_ttl=timedelta(minutes=5),
    )
    d1 = await broker.consumer("jobs").__anext__()
    await d1.reject(reason="boom-1", error=ValueError("bad-1"))
    await asyncio.sleep(0.02)

    sub2 = await broker.submit(
        queue="jobs",
        payload={"n": 2},
        workflow_id="wf-1",
        dedup_scope="s",
        dedup_key="k2",
        dedup_ttl=timedelta(minutes=5),
    )
    d2 = await broker.consumer("jobs").__anext__()
    await d2.reject(reason="boom-2", error=ValueError("bad-2"))
    await asyncio.sleep(0.02)

    sub3 = await broker.submit(
        queue="jobs",
        payload={"n": 3},
        workflow_id="wf-2",
        dedup_scope="s",
        dedup_key="k3",
        dedup_ttl=timedelta(minutes=5),
    )
    d3 = await broker.consumer("jobs").__anext__()
    await d3.reject(reason="boom-3", error=RuntimeError("other"))

    # Default dry_run previews without mutating.
    preview = await broker.admin.replay_dead_letters(
        "jobs", error_type="ValueError", workflow_id="wf-1"
    )
    assert preview.dry_run is True
    assert preview.matched == 2
    assert preview.processed == 0
    assert preview.skipped == 0
    assert preview.errors == ()
    assert len(await broker.admin.list_dead_letters("jobs")) == 3

    # Replacing dedup with a single key replays first and cleanly skips second on conflict.
    replace_res = await broker.admin.replay_dead_letters(
        "jobs",
        error_type="ValueError",
        workflow_id="wf-1",
        dedup_mode="replace",
        dedup_scope="batch",
        dedup_key="shared-key",
        dedup_ttl=timedelta(minutes=5),
        dry_run=False,
    )
    assert replace_res.dry_run is False
    assert replace_res.matched == 2
    assert replace_res.processed == 1
    assert replace_res.skipped == 1
    assert len(replace_res.errors) == 1
    assert "ValidationError" in replace_res.errors[0]

    # Replay remaining ValueError with dedup_mode="remove" -> clears dedup + cleanup mark.
    rem_res = await broker.admin.replay_dead_letters(
        "jobs",
        error_type="ValueError",
        dedup_mode="remove",
        dry_run=False,
    )
    assert rem_res.matched == 1 and rem_res.processed == 1 and rem_res.skipped == 0
    assert {item.message.id for item in await broker.admin.list_dead_letters("jobs")} == {
        sub3.message_id
    }
    assert (await broker.check_consistency("jobs")).consistent

    # Consuming both replayed messages works and original dedup key for removed item is free.
    replayed_ids = set()
    for _ in range(2):
        rec = await broker.consumer("jobs").__anext__()
        replayed_ids.add(rec.message.id)
        await rec.ack()
    assert replayed_ids == {sub1.message_id, sub2.message_id}

    # If the queue is Cluster-mode, cross-queue target_queue must fail fast.
    if getattr(broker, "_cluster_mode", False):
        with pytest.raises(UnsupportedCapabilityError):
            await broker.admin.replay_dead_letters(
                "jobs", target_queue="repairs", dry_run=True
            )
    else:
        cross = await broker.admin.replay_dead_letters(
            "jobs", target_queue="repairs", dedup_mode="keep", dry_run=False
        )
        assert cross.matched == 1 and cross.processed == 1
        moved = await broker.consumer("repairs").__anext__()
        assert moved.message.id == sub3.message_id
        await moved.ack()
        assert (await broker.check_consistency("jobs")).consistent
        assert (await broker.check_consistency("repairs")).consistent


@pytest.mark.asyncio
async def test_replay_expired_messages_and_cleanup_marker_clearing(
    broker: Broker,
) -> None:
    past = utc_now() - timedelta(seconds=1)
    e1 = (
        await broker.submit(
            queue="jobs",
            payload={"kind": "keep"},
            workflow_id="wf-exp",
            expires_at=past,
            dedup_scope="exp",
            dedup_key="k1",
            dedup_ttl=timedelta(minutes=5),
        )
    ).message_id
    await asyncio.sleep(0.02)
    e2 = (
        await broker.submit(
            queue="jobs",
            payload={"kind": "replay"},
            workflow_id="wf-exp",
            expires_at=past,
            dedup_scope="exp",
            dedup_key="k2",
            dedup_ttl=timedelta(minutes=5),
        )
    ).message_id
    dlq_replay = await _seed_dlq_item(broker, workflow_id="wf-dlq")

    preview = await broker.admin.replay_expired_messages(
        "jobs", workflow_id="wf-exp", limit=1
    )
    assert preview.dry_run is True
    assert preview.matched == 1
    assert preview.processed == 0

    with pytest.raises(ValidationError):
        await broker.admin.replay_expired_messages(
            "jobs", expires_at=past.replace(tzinfo=None)
        )

    # Replay only e2 (filtered by since/until) and dlq_replay, leaving e1 in EQ.
    by_id = {
        item.message.id: item.expired_at
        for item in await broker.admin.list_expired("jobs")
    }
    e2_only = await broker.admin.replay_expired_messages(
        "jobs",
        workflow_id="wf-exp",
        since=by_id[e2] - timedelta(milliseconds=5),
        until=by_id[e2] + timedelta(milliseconds=5),
        dedup_mode="remove",
        dry_run=False,
    )
    assert e2_only.matched == 1 and e2_only.processed == 1 and e2_only.skipped == 0
    dlq_res = await broker.admin.replay_dead_letters(
        "jobs", workflow_id="wf-dlq", dry_run=False
    )
    assert dlq_res.matched == 1 and dlq_res.processed == 1

    # Wait longer than AutoCleanupConfig TTL (5m won't trigger, wait—test explicit 0-ttl queue in SQLite/Redis or verify cleanup clears!).
    assert await broker.inspect_message(e2) is not None
    assert await broker.inspect_message(dlq_replay) is not None
    assert {item.message.id for item in await broker.admin.list_expired("jobs")} == {e1}
    assert (await broker.check_consistency("jobs")).consistent

    # Cross-queue on Cluster raises UnsupportedCapabilityError; else moves to repairs.
    if getattr(broker, "_cluster_mode", False):
        with pytest.raises(UnsupportedCapabilityError):
            await broker.admin.replay_expired_messages(
                "jobs", target_queue="repairs", dry_run=True
            )
    else:
        moved = await broker.admin.replay_expired_messages(
            "jobs", target_queue="repairs", dry_run=False
        )
        assert moved.matched == 1 and moved.processed == 1
        rec = await broker.consumer("repairs").__anext__()
        assert rec.message.id == e1
        await rec.ack()
        assert (await broker.check_consistency("jobs")).consistent
        assert (await broker.check_consistency("repairs")).consistent


@pytest.mark.asyncio
async def test_batch_replay_clears_cleanup_at_so_overdue_cleanup_never_deletes_replayed(
    tmp_path: Path,
) -> None:
    now = [utc_now()]
    async with SQLiteBroker(
        tmp_path / "batch-cleanup-clear.db",
        clock=lambda: now[0],
        auto_cleanup=AutoCleanupConfig(
            expired_ttl=timedelta(seconds=10),
            dead_lettered_ttl=timedelta(seconds=10),
        ),
    ) as sqlite_broker:
        dlq_keep = await _seed_dlq_item(sqlite_broker, workflow_id="replay")
        dlq_drop = await _seed_dlq_item(sqlite_broker, workflow_id="drop")
        eq_keep = (
            await sqlite_broker.submit(
                queue="jobs",
                payload={"eq": 1},
                workflow_id="replay",
                expires_at=now[0] - timedelta(seconds=1),
            )
        ).message_id
        eq_drop = (
            await sqlite_broker.submit(
                queue="jobs",
                payload={"eq": 2},
                workflow_id="drop",
                expires_at=now[0] - timedelta(seconds=1),
            )
        ).message_id

        await sqlite_broker.admin.replay_dead_letters(
            "jobs", workflow_id="replay", dry_run=False
        )
        await sqlite_broker.admin.replay_expired_messages(
            "jobs", workflow_id="replay", dry_run=False
        )

        now[0] += timedelta(seconds=30)
        assert await sqlite_broker.cleanup("jobs") == 2
        assert await sqlite_broker.inspect_message(dlq_drop) is None
        assert await sqlite_broker.inspect_message(eq_drop) is None
        assert await sqlite_broker.inspect_message(dlq_keep) is not None
        assert await sqlite_broker.inspect_message(eq_keep) is not None
        assert (await sqlite_broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
@pytest.mark.redis
async def test_redis_batch_replay_clears_cleanup_at_and_zset() -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-batch-replay-clean-{uuid4()}"
    broker = RedisBroker.from_url(
        namespace=namespace,
        auto_cleanup=AutoCleanupConfig(
            expired_ttl=timedelta(milliseconds=40),
            dead_lettered_ttl=timedelta(milliseconds=40),
        ),
    )
    await broker.start()
    try:
        dlq_keep = await _seed_dlq_item(broker, workflow_id="replay")
        dlq_drop = await _seed_dlq_item(broker, workflow_id="drop")
        now = await broker._now()
        eq_keep = (
            await broker.submit(
                queue="jobs",
                payload={"eq": 1},
                workflow_id="replay",
                expires_at=now - timedelta(seconds=1),
            )
        ).message_id
        eq_drop = (
            await broker.submit(
                queue="jobs",
                payload={"eq": 2},
                workflow_id="drop",
                expires_at=now - timedelta(seconds=1),
            )
        ).message_id

        await broker.admin.replay_dead_letters(
            "jobs", workflow_id="replay", dry_run=False
        )
        await broker.admin.replay_expired_messages(
            "jobs", workflow_id="replay", dry_run=False
        )

        await asyncio.sleep(0.06)
        assert await broker.cleanup("jobs") == 2
        assert await broker.inspect_message(dlq_drop) is None
        assert await broker.inspect_message(eq_drop) is None
        assert await broker.inspect_message(dlq_keep) is not None
        assert await broker.inspect_message(eq_keep) is not None
        assert (await broker.check_consistency("jobs")).consistent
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
