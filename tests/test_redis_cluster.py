"""Redis Cluster keyspace mode, capability boundaries, and single-slot runtime tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from taskqx import (
    AutoCleanupConfig,
    ConsumerOptions,
    DedupGuarantee,
    FinishOutcome,
    MessageStatus,
    QueueConfig,
    RedisBroker,
    RedisStringDedupSubmissionStore,
    RedisSubmissionStore,
    SQLiteBroker,
    SubmitRequest,
    TaskMessage,
    UnsupportedCapabilityError,
    ValidationError,
)
from taskqx.broker.redis_calls import redis_cluster_slot


class _CrossSlotEnforcingProxy:
    """Test proxy around real Redis that enforces Redis Cluster CROSSSLOT rules."""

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


@pytest.mark.asyncio
async def test_cluster_capabilities_and_store_compatibility_boundaries() -> None:
    class UnusedRedis:
        pass

    async with SQLiteBroker() as sqlite_broker:
        assert sqlite_broker.capabilities.cross_queue_atomic_batch is True
        assert sqlite_broker.capabilities.cross_queue_replay is True
        assert sqlite_broker.capabilities.global_dedup is True
        assert sqlite_broker.submission_capabilities("jobs").global_dedup is True
        assert sqlite_broker.submission_capabilities("jobs").cross_queue_batch_atomic is True

    standalone = RedisBroker(UnusedRedis())
    assert standalone.capabilities.cross_queue_atomic_batch is True
    assert standalone.capabilities.cross_queue_replay is True
    assert standalone.capabilities.global_dedup is True
    assert standalone.submission_capabilities("jobs").dedup_guarantee is DedupGuarantee.EXACT
    assert standalone.submission_capabilities("jobs").global_dedup is True
    assert standalone.submission_capabilities("jobs").cross_queue_batch_atomic is True

    with pytest.raises(ValidationError, match="cluster_mode"):
        RedisBroker(UnusedRedis(), cluster_mode="yes")  # type: ignore[arg-type]

    cluster = RedisBroker(UnusedRedis(), cluster_mode=True)
    assert cluster.capabilities.cross_queue_atomic_batch is False
    assert cluster.capabilities.cross_queue_replay is False
    assert cluster.capabilities.global_dedup is False
    assert cluster.submission_capabilities("jobs").dedup_guarantee is DedupGuarantee.EXACT
    assert cluster.submission_capabilities("jobs").global_dedup is False
    assert cluster.submission_capabilities("jobs").cross_queue_batch_atomic is False

    # Standalone / global-dedup stores cannot be attached to cluster_mode=True.
    with pytest.raises(UnsupportedCapabilityError):
        RedisBroker(
            UnusedRedis(),
            cluster_mode=True,
            submission_store=RedisStringDedupSubmissionStore(UnusedRedis()),
        )
    with pytest.raises(UnsupportedCapabilityError):
        RedisBroker(
            UnusedRedis(),
            cluster_mode=True,
            submission_store=RedisSubmissionStore(UnusedRedis()),
        )
    with pytest.raises(UnsupportedCapabilityError):
        RedisBroker(
            UnusedRedis(),
            cluster_mode=True,
            submission_stores={
                "default": RedisSubmissionStore(UnusedRedis(), cluster_mode=True),
                "global": RedisStringDedupSubmissionStore(UnusedRedis()),
            },
        )
    with pytest.raises(UnsupportedCapabilityError):
        RedisBroker(
            UnusedRedis(),
            cluster_mode=False,
            submission_store=RedisStringDedupSubmissionStore(
                UnusedRedis(), cluster_mode=True
            ),
        )

    # Cluster-configured stores attach cleanly and expose explicit capabilities.
    profiled = RedisBroker(
        UnusedRedis(),
        cluster_mode=True,
        submission_stores={
            "default": RedisSubmissionStore(UnusedRedis(), cluster_mode=True),
            "exact": RedisStringDedupSubmissionStore(UnusedRedis(), cluster_mode=True),
        },
        queue_submission_profiles={"exact-jobs": "exact"},
    )
    assert profiled.submission_capabilities("plain").dedup_guarantee is DedupGuarantee.NONE
    assert profiled.submission_capabilities("plain").cross_queue_batch_atomic is False
    assert profiled.submission_capabilities("plain").global_dedup is False
    assert profiled.submission_capabilities("exact-jobs").dedup_guarantee is DedupGuarantee.EXACT
    assert profiled.submission_capabilities("exact-jobs").cross_queue_batch_atomic is False
    assert profiled.submission_capabilities("exact-jobs").global_dedup is False

    # Dynamic replacement with a global-dedup store is also blocked.
    cluster.submission_store = RedisStringDedupSubmissionStore(UnusedRedis())
    with pytest.raises(UnsupportedCapabilityError):
        await cluster.submit(queue="jobs", payload={"x": 1})


@pytest.fixture
async def cluster_broker() -> AsyncIterator[RedisBroker]:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cluster-{uuid4()}"
    raw = redis_async.Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    proxy = _CrossSlotEnforcingProxy(raw)
    broker = RedisBroker(
        proxy,
        namespace=namespace,
        cluster_mode=True,
        pending_recovery_seconds=0.0,
    )
    await broker.start()
    try:
        yield broker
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
async def test_cluster_mode_rejects_cross_queue_atomic_batch_and_replay(
    cluster_broker: RedisBroker,
) -> None:
    with pytest.raises(UnsupportedCapabilityError):
        await cluster_broker.submit_many(
            [
                SubmitRequest(queue="q1", payload={"n": 1}),
                SubmitRequest(queue="q2", payload={"n": 2}),
            ],
            atomic=True,
        )
    assert (await cluster_broker.observe_queue("q1")).submitted_total == 0
    assert (await cluster_broker.observe_queue("q2")).submitted_total == 0

    # Non-atomic submit_many across queues is allowed (each item hits 1 slot).
    non_atomic = await cluster_broker.submit_many(
        [
            SubmitRequest(queue="q1", payload={"n": 1}),
            SubmitRequest(queue="q2", payload={"n": 2}),
        ],
        atomic=False,
    )
    assert [item.accepted for item in non_atomic] == [True, True]

    # Single-queue atomic submit_many is allowed and hits 1 slot.
    single_q = await cluster_broker.submit_many(
        [
            SubmitRequest(queue="q1", payload={"n": 3}),
            SubmitRequest(queue="q1", payload={"n": 4}),
        ],
        atomic=True,
    )
    assert [item.accepted for item in single_q] == [True, True]

    # Cross-queue DLQ/EQ replay is explicitly rejected.
    delivery = await cluster_broker.consumer("q1").__anext__()
    await delivery.reject(reason="broken")
    with pytest.raises(UnsupportedCapabilityError):
        await cluster_broker.admin.replay_dead_letter(
            "q1", delivery.message.id, target_queue="q2"
        )
    assert [item.message.id for item in await cluster_broker.admin.list_dead_letters("q1")] == [
        delivery.message.id
    ]

    # Same-queue DLQ replay works cleanly in Cluster mode.
    await cluster_broker.admin.replay_dead_letter(
        "q1", delivery.message.id, target_queue="q1"
    )
    assert await cluster_broker.admin.list_dead_letters("q1") == []

    now = await cluster_broker._now()
    expired = await cluster_broker.submit(
        queue="q1", payload={"expired": True}, expires_at=now - timedelta(seconds=1)
    )
    with pytest.raises(UnsupportedCapabilityError):
        await cluster_broker.admin.replay_expired(
            "q1", expired.message_id, expires_at=None, target_queue="q2"
        )
    assert [item.message.id for item in await cluster_broker.admin.list_expired("q1")] == [
        expired.message_id
    ]
    await cluster_broker.admin.replay_expired(
        "q1", expired.message_id, expires_at=None
    )
    assert await cluster_broker.admin.list_expired("q1") == []


@pytest.mark.asyncio
@pytest.mark.redis
async def test_cluster_mode_full_lifecycle_uses_hash_tags_and_two_step_index_ops(
    cluster_broker: RedisBroker,
) -> None:
    ns = cluster_broker._namespace
    immediate_broker = RedisBroker(
        cluster_broker._redis,
        namespace=ns,
        cluster_mode=True,
        pending_recovery_seconds=0.0,
        queues={
            "jobs": QueueConfig(
                auto_cleanup=AutoCleanupConfig(
                    acked_ttl=timedelta(0),
                    dead_lettered_ttl=timedelta(0),
                    cancelled_ttl=timedelta(0),
                )
            )
        },
    )

    # 1. Queue-scoped dedup uses {ns:queue:<queue>} hash tags and isolates across queues.
    d_jobs_1 = await cluster_broker.submit(
        queue="jobs",
        payload={"v": 1},
        dedup_scope="order",
        dedup_key="ord-1",
        dedup_ttl=timedelta(minutes=5),
    )
    d_jobs_2 = await cluster_broker.submit(
        queue="jobs",
        payload={"v": 2},
        dedup_scope="order",
        dedup_key="ord-1",
        dedup_ttl=timedelta(minutes=5),
    )
    d_other = await cluster_broker.submit(
        queue="other",
        payload={"v": 3},
        dedup_scope="order",
        dedup_key="ord-1",
        dedup_ttl=timedelta(minutes=5),
    )
    assert d_jobs_1.accepted is True
    assert d_jobs_2.accepted is False and d_jobs_2.existing_message_id == d_jobs_1.message_id
    assert d_other.accepted is True
    assert await cluster_broker._redis.get(cluster_broker._keyspace_version_key()) == "3"
    assert cluster_broker._queue_key("jobs", "stream") == f"{{{ns}:queue:jobs}}:stream"
    assert (
        cluster_broker._message_key("jobs", d_jobs_1.message_id)
        == f"{{{ns}:queue:jobs}}:message:{d_jobs_1.message_id}"
    )

    # 2. Immediate ACK cleanup removes message-index via recoverable two-step op.
    processed: list[str] = []
    done = asyncio.Event()

    async def handle(msg: TaskMessage) -> None:
        processed.append(msg.id)
        done.set()

    worker = immediate_broker.worker(
        "jobs",
        handle,
        options=ConsumerOptions(lease_seconds=2.0, poll_interval=0.005),
    )
    runner = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(done.wait(), timeout=3.0)
        for _ in range(100):
            if await immediate_broker.observe_message(d_jobs_1.message_id) is None:
                break
            await asyncio.sleep(0.01)
    finally:
        await worker.close()
        await runner
    assert processed == [d_jobs_1.message_id]
    assert (
        await immediate_broker._redis.hget(
            immediate_broker._message_index_key(), d_jobs_1.message_id
        )
        is None
    )

    # 3. Cancel, delay, DLQ, cleanup_terminal, consistency, health, and delete_queue.
    delayed = await immediate_broker.submit(
        queue="jobs", payload={"delayed": True}, delay=timedelta(seconds=30)
    )
    cancel_res = await immediate_broker.cancel_message(delayed.message_id, reason="stop")
    assert cancel_res.cancelled is True
    assert await immediate_broker.cleanup("jobs") >= 1
    assert (
        await immediate_broker._redis.hget(
            immediate_broker._message_index_key(), delayed.message_id
        )
        is None
    )

    rejected = await immediate_broker.submit(queue="jobs", payload={"fail": True})
    c_del = await immediate_broker.consumer("jobs").__anext__()
    assert await c_del.reject(reason="bad") is FinishOutcome.DEAD_LETTERED
    await immediate_broker.admin.replay_dead_letter(
        "jobs",
        rejected.message_id,
        dedup_mode="replace",
        dedup_scope="re",
        dedup_key="k1",
        dedup_ttl=timedelta(minutes=5),
    )
    reclaimed = await immediate_broker.consumer("jobs").__anext__()
    assert await reclaimed.ack() is FinishOutcome.ACKED

    # Diagnostics, summaries, consistency, and queue deletion all stay single-slot safe.
    assert (await immediate_broker.check_consistency("jobs")).consistent
    assert (await immediate_broker.repair_consistency("jobs")).repairs == ()
    assert (await immediate_broker.health_check()).healthy
    assert [q.queue for q in (await immediate_broker.list_queues()).items] == [
        "jobs",
        "other",
    ]
    assert (await immediate_broker.list_messages("other")).items[0].message.id == d_other.message_id
    assert (await immediate_broker.list_message_summaries("other")).items[0].status is MessageStatus.READY

    assert await immediate_broker.admin.delete_queue("other") == 1
    assert await immediate_broker.observe_message(d_other.message_id) is None
    assert (
        await immediate_broker._redis.hget(
            immediate_broker._message_index_key(), d_other.message_id
        )
        is None
    )


@pytest.mark.asyncio
@pytest.mark.redis
async def test_cluster_keyspace_migration_dry_run_apply_resume_and_conflict() -> None:
    from redis.asyncio import Redis

    namespace = f"taskqx-migrate-v3-{uuid4()}"
    raw = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    standalone = RedisBroker(
        raw,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        auto_cleanup=AutoCleanupConfig(
            acked_ttl=timedelta(seconds=60),
            dead_lettered_ttl=timedelta(seconds=60),
            expired_ttl=timedelta(seconds=60),
            cancelled_ttl=timedelta(seconds=60),
        ),
    )
    await standalone.start()
    try:
        # Seed rich standalone v2 state (ready+dedup, leased w/ PEL, delayed, dlq, eq, cancelled, acked)
        m_ready = await standalone.submit(
            queue="jobs",
            payload={"kind": "ready"},
            dedup_scope="scope1",
            dedup_key="k1",
            dedup_ttl=timedelta(minutes=5),
        )
        m_leased = await standalone.submit(queue="jobs", payload={"kind": "leased"})
        # Consume m_ready first to keep m_leased in PEL, or claim m_ready -> ack, then claim m_leased.
        d1 = await standalone.consumer("jobs").__anext__()
        assert d1.message.id == m_ready.message_id
        await d1.ack()
        # Re-submit a fresh ready message with active dedup.
        m_ready2 = await standalone.submit(
            queue="jobs",
            payload={"kind": "ready2"},
            dedup_scope="scope2",
            dedup_key="k2",
            dedup_ttl=timedelta(minutes=5),
        )
        d2 = await standalone.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=60.0)
        ).__anext__()
        assert d2.message.id == m_leased.message_id

        m_delayed = await standalone.submit(
            queue="jobs", payload={"kind": "delayed"}, delay=timedelta(seconds=30)
        )
        m_dlq = await standalone.submit(queue="jobs", payload={"kind": "dlq"})
        # Claim m_ready2? Note Stream has [m_ready2, m_dlq] -> claim in order.
        d3 = await standalone.consumer("jobs").__anext__()
        assert d3.message.id == m_ready2.message_id
        d4 = await standalone.consumer("jobs").__anext__()
        assert d4.message.id == m_dlq.message_id
        await d4.reject(reason="dlq-migrate")
        # Re-enqueue ready message m_ready3 so READY + stream both exist.
        m_ready3 = await standalone.submit(
            queue="jobs",
            payload={"kind": "ready3"},
            dedup_scope="scope3",
            dedup_key="k3",
            dedup_ttl=timedelta(minutes=5),
        )
        # Reclaim d3 back to ready? Let's just keep d3 leased or ack it: ack d3.
        await d3.ack()

        now = await standalone._now()
        m_eq = await standalone.submit(
            queue="jobs",
            payload={"kind": "eq"},
            expires_at=now - timedelta(seconds=1),
        )
        m_cancelled = await standalone.submit(
            queue="jobs", payload={"kind": "cancel"}, delay=timedelta(seconds=30)
        )
        assert (await standalone.cancel_message(m_cancelled.message_id, reason="stop")).cancelled

        # Also plant a legacy v1 hash (copying an acked message so derived indexes remain consistent).
        v1_id = "legacy-v1-msg"
        v1_fields: dict[Any, Any] = dict(
            await raw.hgetall(standalone._message_key("jobs", m_ready.message_id))
        )
        await raw.hset(standalone._legacy_message_key(v1_id), mapping=v1_fields)

        migrator = RedisBroker(
            raw,
            namespace=namespace,
            cluster_mode=True,
            queues={"jobs": QueueConfig()},
        )
        with pytest.raises(ValidationError, match="target_version"):
            await migrator.migrate_keyspace(target_version="99")

        # 1. Dry-run must leave standalone keys untouched and create zero cluster keys.
        dry = await migrator.migrate_keyspace(dry_run=True)
        assert dry.dry_run is True
        assert dry.target_version == "3"
        assert dry.conflicts == ()
        assert dry.resumed == ()
        for mid in (
            m_ready.message_id,
            m_ready2.message_id,
            m_ready3.message_id,
            m_leased.message_id,
            m_delayed.message_id,
            m_dlq.message_id,
            m_eq.message_id,
            m_cancelled.message_id,
            v1_id,
        ):
            assert mid in dry.migrated
        assert f"{namespace}:queue:jobs:stream" in dry.migrated_keys
        assert await raw.exists(migrator._queue_key("jobs", "stream")) == 0
        assert await raw.get(migrator._keyspace_version_key()) == "2"

        # 2. Conflicts abort apply and never delete conflicting source keys or bump version.
        conflict_msg_target = migrator._message_key("jobs", m_ready3.message_id)
        conflict_stats_target = migrator._queue_key("jobs", "stats")
        await raw.hset(conflict_msg_target, mapping={"queue": "jobs", "status": "acked"})
        await raw.hset(conflict_stats_target, mapping={"submitted_total": "999"})

        conflict_dry = await migrator.migrate_keyspace(dry_run=True)
        assert {issue.name for issue in conflict_dry.conflicts} >= {
            "message_key_conflict",
            "queue_key_conflict",
        }
        conflict_apply = await migrator.migrate_keyspace(dry_run=False)
        assert conflict_apply.conflicts == conflict_dry.conflicts
        assert await raw.exists(standalone._message_key("jobs", m_ready3.message_id)) == 1
        assert await raw.exists(standalone._queue_key("jobs", "stats")) == 1
        assert await raw.get(migrator._keyspace_version_key()) == "2"
        await raw.unlink(conflict_msg_target, conflict_stats_target)

        # 3. Interrupted migration: pre-existing identical target keys appear as resumed.
        delayed_fields: dict[Any, Any] = dict(
            await raw.hgetall(standalone._message_key("jobs", m_delayed.message_id))
        )
        await raw.hset(migrator._message_key("jobs", m_delayed.message_id), mapping=delayed_fields)
        stats_fields: dict[Any, Any] = dict(
            await raw.hgetall(standalone._queue_key("jobs", "stats"))
        )
        await raw.hset(migrator._queue_key("jobs", "stats"), mapping=stats_fields)

        resume_dry = await migrator.migrate_keyspace(dry_run=True)
        assert m_delayed.message_id in resume_dry.resumed
        assert f"{namespace}:queue:jobs:stats" in resume_dry.resumed
        assert m_delayed.message_id not in resume_dry.migrated
        assert resume_dry.conflicts == ()

        applied = await migrator.migrate_keyspace(dry_run=False)
        assert applied.dry_run is False
        assert applied.conflicts == ()
        assert m_delayed.message_id in applied.resumed
        assert m_ready3.message_id in applied.migrated
        assert v1_id in applied.migrated
        assert await raw.get(migrator._keyspace_version_key()) == "3"

        # Old v1/v2 keys are cleaned up; repeat dry-run is empty.
        assert [k async for k in raw.scan_iter(match=f"{namespace}:queue:*")] == []
        assert [k async for k in raw.scan_iter(match=f"{namespace}:message:*")] == []
        assert [k async for k in raw.scan_iter(match=f"{namespace}:dedup:*")] == []
        after = await migrator.migrate_keyspace(dry_run=True)
        assert after.migrated == () and after.resumed == () and after.conflicts == ()

        # 4. Operate the migrated namespace under Cluster mode + CROSSSLOT enforcement!
        runtime = RedisBroker(
            _CrossSlotEnforcingProxy(raw),
            namespace=namespace,
            cluster_mode=True,
            pending_recovery_seconds=0.0,
            auto_cleanup=AutoCleanupConfig(
                acked_ttl=timedelta(seconds=60),
                dead_lettered_ttl=timedelta(seconds=60),
                expired_ttl=timedelta(seconds=60),
                cancelled_ttl=timedelta(seconds=60),
            ),
        )
        await runtime.start()
        assert (await runtime.check_consistency("jobs")).consistent
        assert (await runtime.health_check()).healthy
        assert await raw.pttl(runtime._message_key("jobs", m_ready.message_id)) > 0

        # Active queue-scoped dedup survived migration!
        dup = await runtime.submit(
            queue="jobs",
            payload={"dup": True},
            dedup_scope="scope3",
            dedup_key="k3",
            dedup_ttl=timedelta(minutes=5),
        )
        assert not dup.accepted and dup.existing_message_id == m_ready3.message_id

        claimed = await runtime.consumer("jobs").__anext__()
        assert claimed.message.id == m_ready3.message_id
        assert await claimed.ack() is FinishOutcome.ACKED

        assert [item.message.id for item in await runtime.admin.list_dead_letters("jobs")] == [
            m_dlq.message_id
        ]
        assert [item.message.id for item in await runtime.admin.list_expired("jobs")] == [
            m_eq.message_id
        ]
        await runtime.admin.replay_dead_letter("jobs", m_dlq.message_id)
        replayed = await runtime.consumer("jobs").__anext__()
        assert replayed.message.id == m_dlq.message_id
        assert await replayed.ack() is FinishOutcome.ACKED
        assert (await runtime.check_consistency("jobs")).consistent
        await runtime.close()
    finally:
        await standalone.close()
        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            for pattern in (f"{namespace}:*", f"{{{namespace}:queue:*}}:*"):
                keys = [key async for key in cleanup.scan_iter(match=pattern)]
                if keys:
                    await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_cluster_scan_handles_mapping_cursors_from_cluster_clients() -> None:
    from redis.asyncio import Redis

    namespace = f"taskqx-cluster-scan-{uuid4()}"
    raw = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)

    class _ClusterScanProxy(_CrossSlotEnforcingProxy):
        async def scan(self, cursor: int = 0, **kwargs: Any) -> tuple[dict[str, int], list[str]]:
            next_cursor, batch = await self._client.scan(cursor=cursor, **kwargs)
            return {"node-0": int(next_cursor)}, list(batch)

    broker = RedisBroker(
        _ClusterScanProxy(raw),
        namespace=namespace,
        cluster_mode=True,
        pending_recovery_seconds=0.0,
    )
    await broker.start()
    try:
        for i in range(4):
            await broker.submit(queue="jobs", payload={"i": i})
        page = await broker.list_message_summaries("jobs", limit=2)
        assert len(page.items) == 2
        full = await broker.list_messages("jobs", limit=10)
        assert len(full.items) == 4
        assert await broker.admin.delete_queue("jobs") == 4
    finally:
        await broker.close()
        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            for pattern in (f"{namespace}:*", f"{{{namespace}:queue:*}}:*"):
                keys = [key async for key in cleanup.scan_iter(match=pattern)]
                if keys:
                    await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_cluster_migration_preserves_paused_queue_meta() -> None:
    from redis.asyncio import Redis

    namespace = f"taskqx-cluster-pause-mig-{uuid4()}"
    raw = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    standalone = RedisBroker(raw, namespace=namespace)
    await standalone.start()
    try:
        await standalone.submit(queue="jobs", payload={"n": 1})
        await standalone.pause_queue("jobs")
        assert await standalone.is_queue_paused("jobs") is True

        cluster_migrator = RedisBroker(
            _CrossSlotEnforcingProxy(raw), namespace=namespace, cluster_mode=True
        )
        dry = await cluster_migrator.migrate_keyspace(dry_run=True, target_version="3")
        assert not dry.conflicts
        assert f"{namespace}:queue:jobs:meta" in dry.migrated_keys

        applied = await cluster_migrator.migrate_keyspace(
            dry_run=False, target_version="3"
        )
        assert not applied.conflicts
        assert await cluster_migrator.is_queue_paused("jobs") is True
        assert (await cluster_migrator.observe_queue("jobs")).paused is True
        assert await cluster_migrator._claim("jobs", "c1", 30.0) is None
        await cluster_migrator.resume_queue("jobs")
        delivery = await cluster_migrator.consumer("jobs").__anext__()
        assert await delivery.ack() is FinishOutcome.ACKED
        await cluster_migrator.close()
    finally:
        await standalone.close()
        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            for pattern in (f"{namespace}:*", f"{{{namespace}:queue:*}}:*"):
                keys = [key async for key in cleanup.scan_iter(match=pattern)]
                if keys:
                    await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()
