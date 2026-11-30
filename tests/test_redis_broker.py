"""使用本机 Redis 的 v0.1 生命周期集成测试。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TypedDict
from uuid import uuid4

import pytest

from taskqx import (
    AutoCleanupConfig,
    ConsumerOptions,
    FinishOutcome,
    JsonSerializer,
    LeaseLostError,
    QueueConfig,
    RateLimitConfig,
    RedisBroker,
    RedisStringDedupSubmissionStore,
    RedisSubmissionStore,
    RejectMessage,
    RetryableError,
    RetryPolicy,
    SerializerRegistry,
    SerializerUnavailableError,
    SubmitRequest,
    ValidationError,
)
from tests.support import BinaryJsonSerializer

pytest.importorskip("redis.asyncio")
pytestmark = pytest.mark.redis


@dataclass(frozen=True)
class TypedResize:
    image_id: str
    width: int


class TypedResizeDict(TypedDict):
    image_id: str
    width: int


async def clean(broker: RedisBroker) -> None:
    """只清理本测试随机命名空间下的键，绝不影响其他 Redis 数据。"""

    keys = [
        key async for key in broker._redis.scan_iter(match=f"{broker._namespace}:*")
    ]
    if keys:
        await broker._redis.unlink(*keys)


@pytest.fixture
async def broker() -> AsyncGenerator[RedisBroker, None]:
    """为每个用例隔离 Redis namespace，并在结束后回收测试键。"""

    instance = RedisBroker.from_url(
        namespace=f"taskqx-test-{uuid4()}", pending_recovery_seconds=0.0
    )
    await instance.start()
    try:
        yield instance
    finally:
        await clean(instance)
        await instance.close()


async def receive(broker: RedisBroker):
    """领取一条 jobs 消息。"""

    return await broker.consumer("jobs").__anext__()


async def redis_now(broker: RedisBroker):
    """Create relative timestamps from the backend's authoritative clock."""

    return await broker._now()


@pytest.mark.asyncio
async def test_colon_queue_uses_plain_redis_keys(broker: RedisBroker) -> None:
    submitted = await broker.submit(queue="aa:bb", payload={})

    message_key = broker._message_key("aa:bb", submitted.message_id)
    assert message_key == (
        f"{broker._namespace}:queue:aa:bb:message:{submitted.message_id}"
    )
    assert await broker._redis.exists(message_key)
    assert not [
        key
        async for key in broker._redis.scan_iter(
            match=f"{broker._namespace}:queue:*{{*}}*"
        )
    ]


@pytest.mark.asyncio
async def test_submit_dedup_retry_ack_and_stats(broker: RedisBroker) -> None:
    """验证精确去重、立即重试和确认统计。"""

    first = await broker.submit(
        queue="jobs",
        payload={"id": 1},
        dedup_scope="test",
        dedup_key="one",
        dedup_ttl=timedelta(minutes=1),
    )
    duplicate = await broker.submit(
        queue="jobs",
        payload={"id": 1},
        dedup_scope="test",
        dedup_key="one",
        dedup_ttl=timedelta(minutes=1),
    )
    assert (
        first.accepted
        and not duplicate.accepted
        and duplicate.existing_message_id == first.message_id
    )
    assert await broker._redis.type(broker._queue_key("jobs", "stream")) == "stream"
    delivery = await receive(broker)
    await delivery.retry(reason="temporary")
    assert await broker._redis.zcard(broker._queue_key("jobs", "ready")) == 1
    retried = await receive(broker)
    assert retried.attempt == 2
    await retried.ack()
    assert await broker._redis.zcard(broker._queue_key("jobs", "ready")) == 0
    assert (await broker.inspect("jobs")).acked_total == 1


@pytest.mark.asyncio
async def test_admin_delete_queue_removes_messages_and_dedup_records(
    broker: RedisBroker,
) -> None:
    first = await broker.submit(
        queue="jobs",
        payload={"id": 1},
        dedup_scope="batch",
        dedup_key="one",
        dedup_ttl=timedelta(minutes=1),
    )
    second = await broker.submit(queue="jobs", payload={"id": 2})

    assert await broker.admin.delete_queue("jobs") == 2
    assert await broker.inspect_message(first.message_id) is None
    assert await broker.inspect_message(second.message_id) is None
    assert (await broker.list_queues()).items == ()

    replacement = await broker.submit(
        queue="jobs",
        payload={"id": 3},
        dedup_scope="batch",
        dedup_key="one",
        dedup_ttl=timedelta(minutes=1),
    )
    assert replacement.accepted


@pytest.mark.asyncio
async def test_redis_terminal_operations_are_idempotent(broker: RedisBroker) -> None:
    await broker.submit(queue="jobs", payload={})
    acked = await receive(broker)
    assert await acked.ack() is FinishOutcome.ACKED
    assert await acked.ack() is FinishOutcome.IDEMPOTENT

    await broker.submit(queue="jobs", payload={})
    retried = await receive(broker)
    assert await retried.retry(reason="temporary") is FinishOutcome.RETRIED
    assert await retried.retry(reason="temporary") is FinishOutcome.IDEMPOTENT
    await (await receive(broker)).ack()

    await broker.submit(queue="jobs", payload={}, max_attempts=1)
    limited = await receive(broker)
    assert await limited.retry(reason="limit") is FinishOutcome.DEAD_LETTERED
    assert await limited.retry(reason="limit") is FinishOutcome.IDEMPOTENT

    await broker.submit(queue="jobs", payload={})
    current = await receive(broker)
    assert await current.reject(reason="bad") is FinishOutcome.DEAD_LETTERED
    assert await current.reject(reason="bad") is FinishOutcome.IDEMPOTENT


@pytest.mark.asyncio
async def test_v05_redis_health_reports_schema_and_consumer_group(
    broker: RedisBroker,
) -> None:
    await broker.submit(queue="jobs", payload={})
    delivery = await broker.consumer("jobs").__anext__()
    await delivery.ack()

    report = await broker.health_check()
    checks = {check.name: check for check in report.checks}
    assert report.healthy
    assert checks["schema_version"].status == "ok"
    assert checks["consumer_groups"].status == "ok"

    await broker._redis.set(broker._schema_key(), "999")
    incompatible = await broker.health_check()
    incompatible_checks = {check.name: check for check in incompatible.checks}
    assert not incompatible.healthy
    assert incompatible_checks["schema_version"].status == "error"


@pytest.mark.asyncio
async def test_v05_redis_health_is_read_only_and_reports_missing_configured_group(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unexpected_write(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("health check must not initialize Redis")

    monkeypatch.setattr(broker._redis, "setnx", unexpected_write)
    monkeypatch.setattr(broker._redis, "xgroup_create", unexpected_write)
    readonly_report = await broker.health_check()
    assert readonly_report.healthy

    configured = RedisBroker(
        broker._redis, namespace=broker._namespace, queues={"configured": QueueConfig()}
    )
    report = await configured.health_check()
    checks = {check.name: check for check in report.checks}
    assert not report.healthy
    assert checks["consumer_groups"].status == "error"
    assert "configured" in (checks["consumer_groups"].detail or "")


@pytest.mark.asyncio
async def test_v05_redis_consistency_dry_run_and_repair(broker: RedisBroker) -> None:
    submitted = await broker.submit(queue="jobs", payload={})
    await broker._redis.zrem(broker._queue_key("jobs", "ready"), submitted.message_id)

    report = await broker.check_consistency("jobs")
    assert ("missing_ready_index", submitted.message_id) in {
        (issue.name, issue.message_id) for issue in report.issues
    }
    proposed = await broker.repair_consistency("jobs")
    assert proposed.dry_run
    assert (
        await broker._redis.zscore(
            broker._queue_key("jobs", "ready"), submitted.message_id
        )
        is None
    )
    await broker.repair_consistency("jobs", dry_run=False)
    assert (await broker.check_consistency("jobs")).consistent

    fields = await broker._redis.hgetall(
        broker._message_key("jobs", submitted.message_id)
    )
    await broker._redis.xdel(broker._queue_key("jobs", "stream"), fields["entry_id"])
    assert any(
        issue.name == "missing_stream_entry"
        for issue in (await broker.check_consistency("jobs")).issues
    )
    await broker.repair_consistency("jobs", dry_run=False)
    assert (await broker.check_consistency("jobs")).consistent

    repaired_fields = await broker._redis.hgetall(
        broker._message_key("jobs", submitted.message_id)
    )
    await broker._redis.zrem(broker._queue_key("jobs", "ready"), submitted.message_id)
    await broker._redis.xdel(
        broker._queue_key("jobs", "stream"), repaired_fields["entry_id"]
    )
    lost_all_indexes = await broker.check_consistency("jobs")
    assert {"missing_ready_index", "missing_stream_entry"} <= {
        issue.name for issue in lost_all_indexes.issues
    }
    await broker.repair_consistency("jobs", dry_run=False)
    assert (await broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_v05_redis_consistency_scans_pel_beyond_first_thousand_entries(
    broker: RedisBroker,
) -> None:
    queue = "pel-audit"
    stream = broker._queue_key(queue, "stream")
    await broker._redis.xgroup_create(
        stream, broker._group_name(), id="0", mkstream=True
    )
    total = 1_002
    for index in range(total):
        await broker._redis.xadd(
            stream, {"message_id": f"raw-{index}", "envelope": "unused"}
        )
    received = await broker._redis.xreadgroup(
        broker._group_name(),
        "audit",
        {stream: ">"},
        count=total,
    )
    entries = received[0][1]
    stale_entry_id = entries[-2][0]
    orphan_entry_id = entries[-1][0]
    stale_message_id = "raw-1000"
    await broker._redis.hset(
        broker._message_key(queue, stale_message_id),
        mapping={
            "queue": queue,
            "status": "ready",
            "entry_id": stale_entry_id,
        },
    )
    await broker._redis.xdel(stream, orphan_entry_id)

    report = await broker.check_consistency(queue)
    assert ("stale_pel", stale_message_id, stale_entry_id) in {
        (issue.name, issue.message_id, issue.detail) for issue in report.issues
    }
    assert ("orphan_pel", None, orphan_entry_id) in {
        (issue.name, issue.message_id, issue.detail) for issue in report.issues
    }


@pytest.mark.asyncio
async def test_v05_redis_cleanup_deprecated_keys_is_explicit(
    broker: RedisBroker,
) -> None:
    legacy = f"{broker._namespace}:legacy:old-message"
    await broker._redis.set(legacy, "obsolete")
    assert await broker.cleanup_deprecated_keys() == (legacy,)
    assert await broker._redis.exists(legacy)
    assert await broker.cleanup_deprecated_keys(dry_run=False) == (legacy,)
    assert not await broker._redis.exists(legacy)


@pytest.mark.asyncio
async def test_v07_redis_keyspace_migration_is_explicit_resumable_and_safe(
    broker: RedisBroker,
) -> None:
    submitted = await broker.submit(queue="jobs", payload={"legacy": True})
    queue_key = broker._message_key("jobs", submitted.message_id)
    legacy_key = broker._legacy_message_key(submitted.message_id)
    fields = await broker._redis.hgetall(queue_key)
    await broker._redis.hset(legacy_key, mapping=fields)
    await broker._redis.unlink(queue_key)
    await broker._redis.hdel(broker._message_index_key(), submitted.message_id)

    dry_run = await broker.migrate_keyspace()
    assert dry_run.dry_run and dry_run.migrated == (submitted.message_id,)
    assert await broker._redis.exists(legacy_key)

    applied = await broker.migrate_keyspace(dry_run=False)
    assert not applied.dry_run and applied.migrated == (submitted.message_id,)
    assert not await broker._redis.exists(legacy_key)
    assert await broker._redis.hget(broker._message_index_key(), submitted.message_id) == "jobs"
    assert (await broker.inspect_message(submitted.message_id)).payload == {"legacy": True}  # type: ignore[union-attr]
    assert await broker._redis.get(broker._keyspace_version_key()) == "2"

    await broker._redis.hset(legacy_key, mapping=fields)
    resumed = await broker.migrate_keyspace(dry_run=False)
    assert resumed.resumed == (submitted.message_id,)
    assert not await broker._redis.exists(legacy_key)

    conflicting = dict(fields, status="acked")
    await broker._redis.hset(legacy_key, mapping=conflicting)
    conflict = await broker.migrate_keyspace(dry_run=False)
    assert [(issue.name, issue.message_id) for issue in conflict.conflicts] == [
        ("message_key_conflict", submitted.message_id)
    ]
    assert await broker._redis.exists(legacy_key)


@pytest.mark.asyncio
async def test_v05_redis_reads_legacy_message_without_serializer_identity(
    broker: RedisBroker,
) -> None:
    submitted = await broker.submit(queue="jobs", payload={"legacy": True})
    await broker._redis.hdel(
        broker._message_key("jobs", submitted.message_id),
        "serializer_name",
        "serializer_version",
    )
    inspected = await broker.inspect_message(submitted.message_id)
    assert inspected is not None and inspected.payload == {"legacy": True}
    report = await broker.health_check()
    checks = {check.name: check for check in report.checks}
    assert report.healthy
    assert checks["serializer_registry"].status == "ok"
    assert checks["legacy_serializer_identity"].status == "warning"
    assert checks["unrecoverable_errors"].status == "ok"


@pytest.mark.asyncio
async def test_v04_redis_typed_payloads_worker_poison_and_replay(
    broker: RedisBroker,
) -> None:
    received: list[TypedResizeDict] = []
    completed = asyncio.Event()

    async def handler(message) -> None:  # type: ignore[no-untyped-def]
        received.append(message.payload)
        completed.set()

    worker = broker.worker(
        "jobs",
        handler,
        payload_type=TypedResizeDict,
        options=ConsumerOptions(lease_seconds=1, poll_interval=0.001),
    )
    await worker.start()
    submitted = await broker.submit(
        queue="jobs",
        payload={"image_id": "ok", "width": 10},
        payload_type=TypedResizeDict,
    )
    await asyncio.wait_for(completed.wait(), timeout=1)
    await worker.close()
    assert received == [{"image_id": "ok", "width": 10}]

    invalid = await broker.submit(
        queue="jobs", payload={"image_id": "bad", "width": "10"}
    )
    poison_worker = broker.worker(
        "jobs",
        handler,
        payload_type=TypedResizeDict,
        options=ConsumerOptions(lease_seconds=1, poll_interval=0.001),
    )
    await poison_worker.start()
    for _ in range(200):
        if (await broker.inspect("jobs")).dead_letters == 1:
            break
        await asyncio.sleep(0.005)
    await poison_worker.close()
    assert (await broker.admin.list_dead_letters("jobs"))[
        0
    ].message.id == invalid.message_id

    await broker.admin.replay_dead_letter(
        "jobs",
        invalid.message_id,
        payload=TypedResize("repaired", 20),
        dedup_mode="remove",
    )
    replayed = await broker.inspect_message(invalid.message_id)
    assert replayed is not None
    assert replayed.payload == {"image_id": "repaired", "width": 20}
    assert (
        replayed.payload_schema_name
        == f"{TypedResize.__module__}.{TypedResize.__qualname__}"
    )
    assert submitted.accepted


@pytest.mark.asyncio
async def test_v04_redis_batch_modes_are_atomic_or_per_item(
    broker: RedisBroker,
) -> None:
    atomic = await broker.submit_many(
        [
            SubmitRequest(queue="jobs", payload={"n": 1}),
            SubmitRequest(queue="jobs", payload={"n": 2}),
        ]
    )
    assert [item.accepted for item in atomic] == [True, True]

    items = await broker.submit_many(
        [
            SubmitRequest(queue="jobs", payload={"n": 3}),
            SubmitRequest(queue="bad queue!", payload={"n": 4}),
            SubmitRequest(queue="jobs", payload={"n": 5}),
        ],
        atomic=False,
    )
    assert [item.index for item in items] == [0, 1, 2]
    assert items[0].result is not None and items[0].result.accepted
    assert isinstance(items[1].error, ValidationError)
    assert items[2].result is not None and items[2].result.accepted


@pytest.mark.asyncio
async def test_v03_replay_none_compatibility_and_explicit_null_override(
    broker: RedisBroker,
) -> None:
    submitted = await broker.submit(queue="jobs", payload={"kept": True})
    delivery = await receive(broker)
    await delivery.reject(reason="repair")

    await broker.admin.replay_dead_letter(
        "jobs", submitted.message_id, payload=None, dedup_mode="remove"
    )
    preserved = await broker.inspect_message(submitted.message_id)
    assert preserved is not None and preserved.payload == {"kept": True}

    delivery = await receive(broker)
    await delivery.reject(reason="repair again")
    await broker.admin.replay_dead_letter(
        "jobs",
        submitted.message_id,
        payload=None,
        replace_payload=True,
        dedup_mode="remove",
    )
    replaced = await broker.inspect_message(submitted.message_id)
    assert replaced is not None and replaced.payload is None


@pytest.mark.asyncio
async def test_pydantic_typed_worker_success_and_poison_path(
    broker: RedisBroker,
) -> None:
    pydantic = pytest.importorskip("pydantic")
    Nested = pydantic.create_model("RedisNested", value=(int, ...))
    Model = pydantic.create_model(
        "RedisImageJob",
        image_id=(str, ...),
        created_at=(datetime, ...),
        nested=(Nested, ...),
        note=(str | None, None),
    )
    WrongVersion = pydantic.create_model(
        "RedisImageJob",
        image_id=(str, ...),
        created_at=(datetime, ...),
        nested=(Nested, ...),
        note=(str | None, None),
    )
    WrongVersion.__taskqx_schema_version__ = "2"
    handled = asyncio.Event()

    async def handler(message) -> None:  # type: ignore[no-untyped-def]
        assert isinstance(message.payload, Model)
        handled.set()

    worker = broker.worker(
        "jobs",
        handler,
        payload_type=Model,
        options=ConsumerOptions(lease_seconds=1, poll_interval=0.001),
    )
    await worker.start()
    await broker.submit(
        queue="jobs",
        payload=Model(
            image_id="ok",
            created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            nested={"value": 1},
            note=None,
        ),
    )
    await asyncio.wait_for(handled.wait(), timeout=1)
    await worker.close()

    poison_worker = broker.worker(
        "jobs",
        handler,
        payload_type=WrongVersion,
        options=ConsumerOptions(lease_seconds=1, poll_interval=0.001),
    )
    await poison_worker.start()
    await broker.submit(
        queue="jobs",
        payload=Model(
            image_id="bad",
            created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            nested={"value": 2},
            note=None,
        ),
    )
    for _ in range(200):
        if (await broker.inspect("jobs")).dead_letters == 1:
            break
        await asyncio.sleep(0.005)
    await poison_worker.close()
    assert (await broker.admin.list_dead_letters("jobs"))[0].reason == "poison_payload"


@pytest.mark.asyncio
async def test_delayed_submit_and_retry_are_not_claimed_early(
    broker: RedisBroker,
) -> None:
    submitted = await broker.submit(
        queue="jobs", payload={}, delay=timedelta(milliseconds=40)
    )
    assert (await broker.inspect("jobs")).delayed == 1
    assert (
        await broker._redis.hget(
            broker._message_key("jobs", submitted.message_id), "status"
        )
        == "delayed"
    )
    await asyncio.sleep(0.05)
    delivery = await receive(broker)
    assert delivery.message.id == submitted.message_id
    await delivery.retry(reason="temporary", delay=timedelta(milliseconds=40))
    assert (await broker.inspect("jobs")).delayed == 1
    await asyncio.sleep(0.05)
    retried = await receive(broker)
    assert retried.attempt == 2
    await retried.ack()



@pytest.mark.asyncio
async def test_redis_scheduler_promotes_idle_delayed_message(
    broker: RedisBroker,
) -> None:
    submitted = await broker.submit(
        queue="jobs", payload={"kind": "idle"}, delay=timedelta(milliseconds=50)
    )
    await asyncio.sleep(0.07)

    scheduler = broker.scheduler()
    assert await scheduler.tick() == 1

    delivery = await receive(broker)
    assert delivery.message.id == submitted.message_id
    assert await delivery.ack() is FinishOutcome.ACKED


@pytest.mark.asyncio
async def test_redis_worker_logs_original_traceback_when_retry_exhausted(
    broker: RedisBroker, caplog: pytest.LogCaptureFixture
) -> None:
    async def handler(_message) -> None:
        raise ValueError("secret handler failure")

    caplog.set_level(logging.ERROR, logger="taskqx.worker")
    worker = broker.worker(
        "jobs",
        handler,
        retry_policy=RetryPolicy.fixed(delay=0, max_attempts=1),
    )
    await worker.start()
    await broker.submit(queue="jobs", payload={"secret": "payload"})
    for _ in range(200):
        if (await broker.inspect("jobs")).dead_letters == 1:
            break
        await asyncio.sleep(0.005)
    await worker.close()

    record = next(
        record
        for record in caplog.records
        if record.name == "taskqx.worker"
        and "retry limit exhausted" in record.getMessage()
    )
    assert record.exc_info is not None
    assert record.__dict__["action"] == "retry"
    assert record.__dict__["outcome"] == "dead_lettered"
    assert "secret handler failure" not in record.getMessage()

@pytest.mark.asyncio
async def test_delayed_message_survives_redis_restart() -> None:
    namespace = f"taskqx-delayed-restart-{uuid4()}"
    first = RedisBroker.from_url(namespace=namespace)
    await first.start()
    try:
        submitted = await first.submit(
            queue="jobs", payload={}, delay=timedelta(milliseconds=40)
        )
        await first.close()
        restarted = RedisBroker.from_url(namespace=namespace)
        await restarted.start()
        try:
            await asyncio.sleep(0.05)
            delivery = await receive(restarted)
            assert delivery.message.id == submitted.message_id
            await delivery.ack()
        finally:
            await clean(restarted)
            await restarted.close()
    finally:
        await first.close()


@pytest.mark.asyncio
async def test_redis_worker_concurrency_policy_and_heartbeat(
    broker: RedisBroker,
) -> None:
    active = 0
    maximum = 0
    retry_calls = 0

    async def handler(message) -> None:
        nonlocal active, maximum, retry_calls
        active += 1
        maximum = max(maximum, active)
        kind = message.payload["kind"]
        if kind == "retry" and retry_calls == 0:
            retry_calls += 1
            active -= 1
            raise RetryableError("temporary")
        if kind == "reject":
            active -= 1
            raise RejectMessage("invalid")
        if kind == "long":
            await asyncio.sleep(0.25)
        active -= 1

    worker = broker.worker(
        "jobs",
        handler,
        concurrency=2,
        options=ConsumerOptions(lease_seconds=0.1),
        heartbeat_seconds=0.02,
        retry_policy=RetryPolicy.fixed(delay=0.01, max_attempts=3),
    )
    await worker.start()
    for kind in ("retry", "reject", "long"):
        await broker.submit(queue="jobs", payload={"kind": kind})
    stats = await broker.inspect("jobs")
    for _ in range(200):
        stats = await broker.inspect("jobs")
        if stats.acked_total == 2 and stats.dead_letters == 1:
            break
        await asyncio.sleep(0.005)
    await worker.close()
    letters = await broker.admin.list_dead_letters("jobs")
    assert maximum <= 2 and retry_calls == 1
    assert stats.acked_total == 2 and len(letters) == 1
    assert letters[0].source == "reject"


@pytest.mark.asyncio
async def test_redis_worker_cancellation_reclaims_delivery(broker: RedisBroker) -> None:
    started = asyncio.Event()

    async def handler(_message) -> None:
        started.set()
        await asyncio.Event().wait()

    runner = asyncio.create_task(
        broker.run("jobs", handler, options=ConsumerOptions(lease_seconds=0.01))
    )
    await broker.submit(queue="jobs", payload={})
    await started.wait()
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner
    await asyncio.sleep(0.02)
    recovered = await receive(broker)
    assert recovered.attempt == 2
    await recovered.ack()


@pytest.mark.asyncio
async def test_redis_delayed_message_expiring_before_due_goes_to_eq(
    broker: RedisBroker,
) -> None:
    now = await redis_now(broker)
    submitted = await broker.submit(
        queue="jobs",
        payload={},
        delay=timedelta(milliseconds=40),
        expires_at=now + timedelta(milliseconds=10),
    )
    await asyncio.sleep(0.05)
    stats = await broker.inspect("jobs")
    assert stats.ready == 0 and stats.delayed == 0 and stats.expired == 1
    assert any(
        item.message.id == submitted.message_id
        for item in await broker.admin.list_expired("jobs")
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("ttl", [timedelta(), timedelta(milliseconds=-1)])
async def test_explicit_invalid_dedup_ttl_never_falls_back_to_default(
    broker: RedisBroker, ttl: timedelta
) -> None:
    broker._default_dedup_ttl = timedelta(hours=1)
    with pytest.raises(ValidationError):
        await broker.submit(
            queue="jobs", payload={}, dedup_scope="s", dedup_key="x", dedup_ttl=ttl
        )


@pytest.mark.asyncio
async def test_binary_serializer_identity_and_ready_index(broker: RedisBroker) -> None:
    broker._serializer = BinaryJsonSerializer()
    submitted = await broker.submit(queue="jobs", payload={"binary": True})
    state = await broker._redis.hgetall(
        broker._message_key("jobs", submitted.message_id)
    )
    assert (state["serializer_name"], state["serializer_version"]) == (
        "binary-json",
        "7",
    )
    assert await broker._redis.zcard(broker._queue_key("jobs", "ready")) == 1
    summaries = await broker.list_message_summaries("jobs")
    assert summaries.items[0].message_id == submitted.message_id
    assert summaries.items[0].serializer_name == "binary-json"
    broker._serializer = JsonSerializer()
    with pytest.raises(SerializerUnavailableError):
        await broker.list_messages("jobs")
    broker._serializer = BinaryJsonSerializer()
    stats = await broker.inspect("jobs")
    assert stats.ready == 1 and stats.earliest_ready_at is not None
    delivery = await receive(broker)
    assert delivery.message.payload == {"binary": True}
    await delivery.ack()


@pytest.mark.asyncio
async def test_redis_status_indexes_obey_lifecycle_invariants(
    broker: RedisBroker,
) -> None:
    submitted = await broker.submit(queue="jobs", payload={})
    message_key = broker._message_key("jobs", submitted.message_id)
    stream = broker._queue_key("jobs", "stream")
    ready = broker._queue_key("jobs", "ready")
    leases = broker._queue_key("jobs", "leases")
    assert (await broker._redis.hget(message_key, "status")) == "ready"
    assert await broker._redis.zscore(ready, submitted.message_id) is not None
    assert any(
        fields["message_id"] == submitted.message_id
        for _, fields in await broker._redis.xrange(stream)
    )
    delivery = await receive(broker)
    assert (await broker._redis.hget(message_key, "status")) == "leased"
    assert await broker._redis.zscore(ready, submitted.message_id) is None
    assert await broker._redis.zscore(leases, submitted.message_id) is not None
    await delivery.reject(reason="bad")
    assert (await broker._redis.hget(message_key, "status")) == "dead_lettered"
    assert submitted.message_id in await broker._redis.lrange(
        broker._queue_key("jobs", "dlq"), 0, -1
    )


@pytest.mark.asyncio
async def test_reject_lease_reclaim_and_expiry(broker: RedisBroker) -> None:
    """验证 DLQ、租约回收和 EQ。"""

    rejected = await broker.submit(queue="jobs", payload={"kind": "reject"})
    await (await receive(broker)).reject(reason="invalid")
    assert (await broker.admin.list_dead_letters("jobs"))[
        0
    ].message.id == rejected.message_id

    await broker.submit(queue="jobs", payload={"kind": "lease"}, max_attempts=1)
    leased = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=0.001)
    ).__anext__()
    await asyncio.sleep(0.01)
    await broker.maintain("jobs")
    assert any(
        item.message.id == leased.message.id
        for item in await broker.admin.list_dead_letters("jobs")
    )

    expired = await broker.submit(
        queue="jobs",
        payload={"kind": "expired"},
        expires_at=await redis_now(broker) - timedelta(seconds=1),
    )
    assert any(
        item.message.id == expired.message_id
        for item in await broker.admin.list_expired("jobs")
    )


@pytest.mark.asyncio
async def test_stale_lease_cannot_ack_and_expired_message_can_replay(
    broker: RedisBroker,
) -> None:
    """回收后的旧 delivery 无权终结消息，EQ 消息可按新策略重放。"""

    await broker.submit(queue="jobs", payload={"kind": "lease"})
    old = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=0.001)
    ).__anext__()
    await asyncio.sleep(0.01)
    current = await receive(broker)
    with pytest.raises(LeaseLostError):
        await old.ack()
    await current.ack()

    result = await broker.submit(
        queue="jobs",
        payload={"kind": "expiry"},
        expires_at=await redis_now(broker) - timedelta(seconds=1),
    )
    await broker.admin.replay_expired("jobs", result.message_id, expires_at=None)
    replayed = await receive(broker)
    assert replayed.message.id == result.message_id


@pytest.mark.asyncio
async def test_replay_can_remove_or_replace_dedup_without_losing_dlq(
    broker: RedisBroker,
) -> None:
    first = await broker.submit(
        queue="jobs",
        payload={},
        dedup_scope="old",
        dedup_key="one",
        dedup_ttl=timedelta(minutes=1),
    )
    await (await receive(broker)).reject(reason="repair")
    await broker.admin.replay_dead_letter("jobs", first.message_id, reuse_dedup=False)
    assert (
        await broker.submit(
            queue="jobs",
            payload={},
            dedup_scope="old",
            dedup_key="one",
            dedup_ttl=timedelta(minutes=1),
        )
    ).accepted

    replayed = await receive(broker)
    await replayed.reject(reason="replace")
    taken = await broker.submit(
        queue="jobs",
        payload={},
        dedup_scope="replace",
        dedup_key="taken",
        dedup_ttl=timedelta(minutes=1),
    )
    with pytest.raises(ValidationError, match="其他消息"):
        await broker.admin.replay_dead_letter(
            "jobs",
            first.message_id,
            reuse_dedup=False,
            dedup_scope="replace",
            dedup_key="taken",
            dedup_ttl=timedelta(minutes=1),
        )
    assert any(
        letter.message.id == first.message_id
        for letter in await broker.admin.list_dead_letters("jobs")
    )
    assert taken.accepted


@pytest.mark.asyncio
async def test_pel_gap_is_recovered_after_consumer_crash(broker: RedisBroker) -> None:
    """XREADGROUP 后、状态领取 Lua 前崩溃的消息必须重新进入可消费 Stream。"""

    submitted = await broker.submit(queue="jobs", payload={"kind": "pel-gap"})
    await broker._ensure_group("jobs")
    stream = broker._queue_key("jobs", "stream")
    received = await broker._redis.xreadgroup(
        broker._group_name(), "crashed-worker", {stream: ">"}, count=1
    )
    assert received
    await broker.maintain("jobs")
    recovered = await receive(broker)
    assert recovered.message.id == submitted.message_id
    await recovered.ack()


@pytest.mark.asyncio
async def test_expired_lease_cannot_be_terminated_or_extended(
    broker: RedisBroker,
) -> None:
    """维护循环尚未来得及执行时，失效租约也不能终结或续租。"""

    await broker.submit(queue="jobs", payload={"kind": "expired-lease"})
    delivery = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=0.001)
    ).__anext__()
    await asyncio.sleep(0.01)
    with pytest.raises(LeaseLostError):
        await delivery.ack()
    with pytest.raises(LeaseLostError):
        await delivery.extend_lease(seconds=1)


@pytest.mark.asyncio
async def test_extend_lease_is_capped_by_message_expiry(broker: RedisBroker) -> None:
    await broker.submit(
        queue="jobs",
        payload={},
        expires_at=await redis_now(broker) + timedelta(seconds=30),
    )
    delivery = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=1)
    ).__anext__()
    extended = await delivery.extend_lease(seconds=300)
    assert delivery.message.expires_at is not None
    assert extended <= delivery.message.expires_at


@pytest.mark.asyncio
async def test_initial_expiry_and_expired_ack_keep_indexes_and_stats_consistent(
    broker: RedisBroker,
) -> None:
    initial = await broker.submit(
        queue="jobs",
        payload={},
        expires_at=await redis_now(broker) - timedelta(seconds=1),
    )
    assert (
        await broker._redis.zscore(
            broker._queue_key("jobs", "expiry"), initial.message_id
        )
        is None
    )

    active = await broker.submit(
        queue="jobs",
        payload={},
        expires_at=await redis_now(broker) + timedelta(seconds=1),
    )
    delivery = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=2)
    ).__anext__()
    assert delivery.message.id == active.message_id
    await asyncio.sleep(1.05)
    await delivery.ack()
    state = await broker._redis.hgetall(
        broker._message_key("jobs", active.message_id)
    )
    assert state["status"] == "expired"
    assert int((await broker.inspect("jobs")).acked_total) == 0
    assert all(
        field not in state
        for field in (
            "consumer_id",
            "delivery_id",
            "lease_token",
            "claimed_at",
            "lease_until",
        )
    )


@pytest.mark.asyncio
async def test_claim_time_expiry_publishes_one_event_and_metric(
    broker: RedisBroker, monkeypatch
) -> None:  # type: ignore[no-untyped-def]
    class Metrics:
        def __init__(self) -> None:
            self.increments: list[str] = []

        async def increment(self, name, value=1, **labels):  # type: ignore[no-untyped-def]
            self.increments.append(name)

        async def observe(self, name, value, **labels):  # type: ignore[no-untyped-def]
            pass

    class Sink:
        def __init__(self) -> None:
            self.events: list[object] = []

        async def emit(self, event) -> None:  # type: ignore[no-untyped-def]
            self.events.append(event)

    async def skip_maintenance(_queue=None) -> int:  # type: ignore[no-untyped-def]
        return 0

    metrics, sink = Metrics(), Sink()
    broker.metrics, broker.event_sink = metrics, sink
    submitted = await broker.submit(
        queue="jobs",
        payload={},
        expires_at=await redis_now(broker) + timedelta(milliseconds=50),
    )
    await asyncio.sleep(0.06)
    monkeypatch.setattr(broker, "maintain", skip_maintenance)
    assert await broker._claim("jobs", "claim-expiry", 10) is None
    assert [item.message.id for item in await broker.admin.list_expired("jobs")] == [
        submitted.message_id
    ]
    assert metrics.increments.count("expired_total") == 1
    assert [item.event_name for item in sink.events].count("expired") == 1  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_extend_lease_expiry_commits_eq_transition_and_observability(
    broker: RedisBroker,
) -> None:
    class Metrics:
        def __init__(self) -> None:
            self.increments: list[str] = []

        async def increment(self, name, value=1, **labels):  # type: ignore[no-untyped-def]
            self.increments.append(name)

        async def observe(self, name, value, **labels):  # type: ignore[no-untyped-def]
            pass

    class Sink:
        def __init__(self) -> None:
            self.events: list[object] = []

        async def emit(self, event) -> None:  # type: ignore[no-untyped-def]
            self.events.append(event)

    metrics, sink = Metrics(), Sink()
    broker.metrics, broker.event_sink = metrics, sink
    submitted = await broker.submit(
        queue="jobs",
        payload={},
        expires_at=await redis_now(broker) + timedelta(milliseconds=50),
    )
    delivery = await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=10)
    ).__anext__()
    await asyncio.sleep(0.06)
    with pytest.raises(LeaseLostError, match="过期"):
        await delivery.extend_lease(seconds=1)
    assert [item.message.id for item in await broker.admin.list_expired("jobs")] == [
        submitted.message_id
    ]
    assert metrics.increments.count("expired_total") == 1
    assert [item.event_name for item in sink.events].count("expired") == 1  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_queue_profiles_route_submissions_and_reject_mixed_batches() -> None:
    namespace = f"taskqx-profile-{uuid4()}"
    instance = RedisBroker.from_url(
        namespace=namespace,
        submission_stores={
            "default": lambda broker: RedisSubmissionStore(broker),
            "exact": lambda broker: RedisStringDedupSubmissionStore(broker),
        },
        queue_submission_profiles={"exact-jobs": "exact"},
    )
    await instance.start()
    try:
        assert (
            instance.submission_capabilities("plain-jobs").dedup_guarantee.value
            == "none"
        )
        assert (
            instance.submission_capabilities("exact-jobs").dedup_guarantee.value
            == "exact"
        )
        assert instance.submission_capabilities("exact-jobs").batch_submit
        assert instance.submission_capabilities("exact-jobs").batch_atomic
        results = await instance.submit_many(
            [
                SubmitRequest(
                    queue="exact-jobs",
                    payload={"n": 1},
                    dedup_scope="s",
                    dedup_key="same",
                    dedup_ttl=timedelta(minutes=1),
                ),
                SubmitRequest(
                    queue="exact-jobs",
                    payload={"n": 3},
                    dedup_scope="s",
                    dedup_key="same",
                    dedup_ttl=timedelta(minutes=1),
                ),
            ]
        )
        assert [result.accepted for result in results] == [True, False]
        with pytest.raises(ValidationError, match="混合"):
            await instance.submit_many(
                [
                    SubmitRequest(queue="exact-jobs", payload={"n": 1}),
                    SubmitRequest(queue="plain-jobs", payload={"n": 2}),
                ]
            )
        assert (await instance.inspect("plain-jobs")).submitted_total == 0
    finally:
        await clean(instance)
        await instance.close()


@pytest.mark.asyncio
async def test_redis_maintenance_emits_expiry_reclaim_and_dlq_events(
    broker: RedisBroker,
) -> None:
    class Sink:
        def __init__(self) -> None:
            self.events: list[object] = []

        async def emit(self, event) -> None:  # type: ignore[no-untyped-def]
            self.events.append(event)

    sink = Sink()
    broker.event_sink = sink
    await broker.submit(
        queue="jobs",
        payload={},
        delay=timedelta(milliseconds=40),
        expires_at=await redis_now(broker) + timedelta(milliseconds=10),
    )
    await asyncio.sleep(0.05)
    await broker.maintain("jobs")

    await broker.submit(queue="jobs", payload={})
    await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=0.01)
    ).__anext__()
    await asyncio.sleep(0.02)
    await broker.maintain("jobs")
    await (await broker.consumer("jobs").__anext__()).ack()

    await broker.submit(queue="jobs", payload={}, max_attempts=1)
    await broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=0.01)
    ).__anext__()
    await asyncio.sleep(0.02)
    await broker.maintain("jobs")

    names = [event.event_name for event in sink.events]  # type: ignore[attr-defined]
    assert "expired" in names and "reclaimed" in names and "dead_lettered" in names
    assert all(event.backend == "redis" for event in sink.events)  # type: ignore[attr-defined]


def test_redis_namespace_must_be_a_safe_persistent_identifier() -> None:
    class UnusedRedis:
        pass

    for namespace in ("", ":leading-colon", ":", "has{tag}", "中文", "x" * 256):
        with pytest.raises(ValidationError, match="namespace"):
            RedisBroker(UnusedRedis(), namespace=namespace)

    assert RedisBroker(UnusedRedis(), namespace="with:colon")._namespace == "with:colon"
    assert (
        RedisBroker(
            UnusedRedis(), namespace="_legacy", allow_legacy_names=True
        )._namespace
        == "_legacy"
    )
    assert (
        RedisBroker(
            UnusedRedis(), consistency_pel_page_size=17
        )._consistency_pel_page_size
        == 17
    )
    with pytest.raises(ValidationError, match="consistency_pel_page_size"):
        RedisBroker(UnusedRedis(), consistency_pel_page_size=0)


@pytest.mark.asyncio
async def test_redis_serializer_registry_decodes_historical_message() -> None:
    namespace = f"taskqx-registry-{uuid4()}"
    writer = RedisBroker.from_url(
        namespace=namespace, serializer=BinaryJsonSerializer()
    )
    await writer.start()
    try:
        await writer.submit(queue="jobs", payload={"binary": True})
        reader = RedisBroker.from_url(
            namespace=namespace,
            serializer=JsonSerializer(),
            serializer_registry=SerializerRegistry([BinaryJsonSerializer()]),
        )
        await reader.start()
        try:
            assert (await receive(reader)).message.payload == {"binary": True}
        finally:
            await reader.close()
    finally:
        await clean(writer)
        await writer.close()


@pytest.mark.asyncio
async def test_ack_tombstone_scheduler_deletes_only_due_acked_messages(
    broker: RedisBroker,
) -> None:
    fast_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        default_ack_tombstone_ttl=timedelta(milliseconds=30),
    )
    submitted = await fast_broker.submit(
        queue="jobs", payload={}, workflow_id="billing", parent_id="origin"
    )
    assert await (await receive(fast_broker)).ack() is FinishOutcome.ACKED
    state = await fast_broker._redis.hgetall(
        fast_broker._message_key("jobs", submitted.message_id)
    )
    assert state["status"] == "acked" and "acked_at" in state
    assert await fast_broker._redis.zcard(fast_broker._queue_key("jobs", "retention")) == 1

    await asyncio.sleep(0.04)
    assert await fast_broker.maintain("jobs") == 1
    assert await fast_broker.inspect_message(submitted.message_id) is None
    tombstone = (await fast_broker.list_message_summaries("jobs")).items[0]
    assert tombstone.message_id == submitted.message_id
    assert tombstone.payload_pruned and tombstone.acked_at is not None
    assert (tombstone.workflow_id, tombstone.parent_id) == ("billing", "origin")
    state = await fast_broker._redis.hgetall(
        fast_broker._message_key("jobs", submitted.message_id)
    )
    assert "envelope" not in state and state["payload_pruned"] == "1"
    assert await fast_broker._redis.zcard(fast_broker._queue_key("jobs", "retention")) == 0
    assert (await fast_broker.inspect("jobs")).acked_total == 1


@pytest.mark.asyncio
async def test_redis_auto_cleanup_deletes_acked_message_and_sets_pexpire(
    broker: RedisBroker,
) -> None:
    fast_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        default_ack_tombstone_ttl=timedelta(milliseconds=30),
        auto_cleanup=AutoCleanupConfig(acked_ttl=timedelta(milliseconds=80)),
    )
    submitted = await fast_broker.submit(queue="jobs", payload={"k": "v"})
    assert await (await receive(fast_broker)).ack() is FinishOutcome.ACKED

    msg_key = fast_broker._message_key("jobs", submitted.message_id)
    assert await fast_broker._redis.pttl(msg_key) > 0
    assert (
        await fast_broker._redis.zcard(
            fast_broker._queue_key("jobs", "cleanup:acked")
        )
        == 1
    )

    await asyncio.sleep(0.1)
    assert await fast_broker.cleanup("jobs") == 1
    assert await fast_broker._redis.exists(msg_key) == 0
    assert (
        await fast_broker._redis.hexists(
            fast_broker._message_index_key(), submitted.message_id
        )
        == 0
    )
    assert (
        await fast_broker._redis.zcard(
            fast_broker._queue_key("jobs", "cleanup:acked")
        )
        == 0
    )
    assert (await fast_broker.inspect("jobs")).acked_total == 1
    assert (await fast_broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_redis_immediate_ack_cleanup_deletes_synchronously(
    broker: RedisBroker,
) -> None:
    fast_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        auto_cleanup=AutoCleanupConfig(acked_ttl=timedelta(0)),
    )
    submitted = await fast_broker.submit(queue="jobs", payload={"imm": True})
    assert await (await receive(fast_broker)).ack() is FinishOutcome.ACKED

    assert (
        await fast_broker._redis.exists(
            fast_broker._message_key("jobs", submitted.message_id)
        )
        == 0
    )
    assert (
        await fast_broker._redis.hexists(
            fast_broker._message_index_key(), submitted.message_id
        )
        == 0
    )
    assert (await fast_broker.inspect("jobs")).acked_total == 1


@pytest.mark.asyncio
async def test_redis_expired_and_dead_letter_cleanup_and_background_sweep(
    broker: RedisBroker,
) -> None:
    fast_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        auto_cleanup=AutoCleanupConfig(
            acked_ttl=timedelta(milliseconds=40),
            expired_ttl=timedelta(milliseconds=40),
            dead_lettered_ttl=timedelta(milliseconds=40),
            interval=timedelta(milliseconds=10),
        ),
    )
    now = await fast_broker._now()
    exp_del = await fast_broker.submit(
        queue="jobs", payload={"exp": 1}, expires_at=now - timedelta(seconds=1)
    )
    exp_keep = await fast_broker.submit(
        queue="jobs", payload={"exp": 2}, expires_at=now - timedelta(seconds=1)
    )
    dlq_del = await fast_broker.submit(queue="jobs", payload={"dlq": 1})
    dlq_keep = await fast_broker.submit(queue="jobs", payload={"dlq": 2})

    d1 = await receive(fast_broker)
    assert d1.message.id == dlq_del.message_id
    await d1.reject(reason="bad")
    d2 = await receive(fast_broker)
    assert d2.message.id == dlq_keep.message_id
    await d2.reject(reason="bad")

    await fast_broker.admin.replay_expired(
        "jobs", exp_keep.message_id, expires_at=None
    )
    await fast_broker.admin.replay_dead_letter("jobs", dlq_keep.message_id)

    await asyncio.sleep(0.06)
    assert await fast_broker.cleanup("jobs") == 2
    assert await fast_broker.inspect_message(exp_del.message_id) is None
    assert await fast_broker.inspect_message(dlq_del.message_id) is None
    assert await fast_broker.inspect_message(exp_keep.message_id) is not None
    assert await fast_broker.inspect_message(dlq_keep.message_id) is not None
    assert (await fast_broker.check_consistency("jobs")).consistent

    # Background cleanup triggered by consumer without explicit scheduler.
    d_r1 = await receive(fast_broker)
    assert await d_r1.ack() is FinishOutcome.ACKED
    d_r2 = await receive(fast_broker)
    assert await d_r2.ack() is FinishOutcome.ACKED
    await asyncio.sleep(0.06)
    assert await fast_broker._claim("jobs", "bg-cleaner", 30.0) is None
    await asyncio.sleep(0.05)
    assert await fast_broker._redis.zcard(
        fast_broker._queue_key("jobs", "cleanup:acked")
    ) == 0
    await fast_broker._maintenance.close()


@pytest.mark.asyncio
async def test_redis_scripts_use_evalsha_and_recover_after_script_flush(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    original_evalsha = broker._redis.evalsha
    original_script_load = broker._redis.script_load

    async def tracked_eval(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("Redis client with evalsha must not fall back to eval")

    async def tracked_evalsha(*args: object, **kwargs: object) -> object:
        events.append("evalsha")
        return await original_evalsha(*args, **kwargs)

    async def tracked_script_load(*args: object, **kwargs: object) -> object:
        events.append("script_load")
        return await original_script_load(*args, **kwargs)

    monkeypatch.setattr(broker._redis, "eval", tracked_eval)
    monkeypatch.setattr(broker._redis, "evalsha", tracked_evalsha)
    monkeypatch.setattr(broker._redis, "script_load", tracked_script_load)

    await broker._redis.script_flush()
    first = await broker.submit(queue="jobs", payload={"step": 1})
    assert "evalsha" in events and "script_load" in events

    events.clear()
    second = await broker.submit(queue="jobs", payload={"step": 2})
    assert second.accepted
    assert events == ["evalsha"]

    # Flush again mid-flight; claim, reject, maintain, and replay must reload and recover.
    await broker._redis.script_flush()
    events.clear()
    delivery = await receive(broker)
    assert delivery.message.id == first.message_id
    assert await delivery.reject(reason="flush-test") is FinishOutcome.DEAD_LETTERED
    assert "script_load" in events

    await broker._redis.script_flush()
    events.clear()
    await broker.admin.replay_dead_letter("jobs", first.message_id, dedup_mode="remove")
    assert "script_load" in events

    d1 = await receive(broker)
    assert await d1.ack() is FinishOutcome.ACKED
    d2 = await receive(broker)
    assert await d2.ack() is FinishOutcome.ACKED
    assert {d1.message.id, d2.message.id} == {first.message_id, second.message_id}
    assert (await broker.inspect("jobs")).acked_total == 2


@pytest.mark.asyncio
async def test_redis_maintenance_processes_bounded_batch_with_one_lua_call_per_category(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    from taskqx.broker.redis_scripts import (
        CLEANUP_ACKED_BATCH,
        DUE_DELAYED_BATCH,
        EXPIRE_BATCH,
        RECLAIM_LEASE_BATCH,
    )

    with pytest.raises(ValidationError, match="maintenance_batch_size"):
        RedisBroker(broker._redis, namespace=broker._namespace, maintenance_batch_size=0)
    with pytest.raises(ValidationError, match="maintenance_batch_size"):
        RedisBroker(broker._redis, namespace=broker._namespace, maintenance_batch_size=True)  # type: ignore[arg-type]

    bounded = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        maintenance_batch_size=3,
        default_ack_tombstone_ttl=timedelta(milliseconds=120),
    )
    with pytest.raises(ValidationError, match="batch_size"):
        await bounded.maintain("jobs", batch_size=0)

    for index in range(5):
        await bounded.submit(queue="jobs", payload={"kind": "acked", "i": index})
        ack_delivery = await bounded.consumer("jobs").__anext__()
        assert ack_delivery.message.payload["kind"] == "acked"
        assert await ack_delivery.ack() is FinishOutcome.ACKED

    for index in range(5):
        await bounded.submit(queue="jobs", payload={"kind": "lease", "i": index})
        lease_delivery = await bounded.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=0.12)
        ).__anext__()
        assert lease_delivery.message.payload["kind"] == "lease"

    now = await redis_now(bounded)
    for index in range(5):
        await bounded.submit(
            queue="jobs",
            payload={"kind": "delayed", "i": index},
            delay=timedelta(milliseconds=120),
        )
        await bounded.submit(
            queue="jobs",
            payload={"kind": "expiry", "i": index},
            expires_at=now + timedelta(milliseconds=120),
        )

    await asyncio.sleep(0.18)

    # Pre-warm batch scripts so we can count exact steady-state evalsha calls.
    sha_to_name = {
        hashlib.sha1(script.encode("utf-8")).hexdigest(): name
        for name, script in (
            ("due_delayed_batch", DUE_DELAYED_BATCH),
            ("expire_batch", EXPIRE_BATCH),
            ("reclaim_lease_batch", RECLAIM_LEASE_BATCH),
            ("cleanup_acked_batch", CLEANUP_ACKED_BATCH),
        )
    }
    for script in (
        DUE_DELAYED_BATCH,
        EXPIRE_BATCH,
        RECLAIM_LEASE_BATCH,
        CLEANUP_ACKED_BATCH,
    ):
        await bounded._redis.script_load(script)

    evalsha_counts: dict[str, int] = {}
    zrange_calls: list[tuple[str, int | None, int | None]] = []
    original_evalsha = bounded._redis.evalsha
    original_zrangebyscore = bounded._redis.zrangebyscore

    async def spy_evalsha(sha: str, numkeys: int, *items: object) -> object:
        name = sha_to_name.get(sha, sha)
        evalsha_counts[name] = evalsha_counts.get(name, 0) + 1
        return await original_evalsha(sha, numkeys, *items)

    async def spy_zrangebyscore(
        key: str,
        min_score: object,
        max_score: object,
        start: int | None = None,
        num: int | None = None,
        **kwargs: object,
    ) -> object:
        zrange_calls.append((key, start, num))
        return await original_zrangebyscore(
            key, min_score, max_score, start=start, num=num, **kwargs
        )

    monkeypatch.setattr(bounded._redis, "evalsha", spy_evalsha)
    monkeypatch.setattr(bounded._redis, "zrangebyscore", spy_zrangebyscore)

    first_round = await bounded.maintain("jobs")
    assert first_round == 12
    assert evalsha_counts == {
        "due_delayed_batch": 1,
        "expire_batch": 1,
        "reclaim_lease_batch": 1,
        "cleanup_acked_batch": 1,
    }
    assert {
        key.rsplit(":", 1)[-1]: (start, num) for key, start, num in zrange_calls
    }.items() >= {
        "delayed": (0, 3),
        "expiry": (0, 3),
        "leases": (0, 3),
        "retention": (0, 3),
    }.items()

    mid = await bounded.observe_queue("jobs")
    assert mid.delayed == 2
    assert mid.leased == 2
    assert mid.expired == 3
    assert mid.ready == 8
    assert mid.reclaimed_total == 3

    second_round = await bounded.maintain("jobs")
    assert second_round == 8
    final = await bounded.observe_queue("jobs")
    assert final.delayed == 0
    assert final.leased == 0
    assert final.expired == 5
    assert final.ready == 10
    assert final.reclaimed_total == 5
    assert (await bounded.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_redis_health_check_is_bounded_avoids_full_scan_and_hgetall(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(ValidationError, match="health_sample_size"):
        RedisBroker(broker._redis, namespace=broker._namespace, health_sample_size=0)
    with pytest.raises(ValidationError, match="health_sample_size"):
        RedisBroker(broker._redis, namespace=broker._namespace, health_sample_size=True)  # type: ignore[arg-type]

    for index in range(30):
        await broker.submit(queue="jobs", payload={"i": index})
    for index in range(10):
        await broker.submit(queue="other", payload={"i": index})
    # Consume once so consumer groups exist for both queues.
    await (await receive(broker)).ack()
    await (await broker.consumer("other").__anext__()).ack()

    writer = RedisBroker(
        broker._redis, namespace=broker._namespace, serializer=BinaryJsonSerializer()
    )
    await writer.submit(queue="jobs", payload={"binary": True})

    reader = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        health_sample_size=5,
    )
    compatible = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        serializer_registry=SerializerRegistry(
            [JsonSerializer(), BinaryJsonSerializer()]
        ),
        health_sample_size=5,
    )

    scan_patterns: list[str] = []
    hgetall_keys: list[str] = []
    hmget_keys: list[str] = []
    original_scan = reader._redis.scan
    original_scan_iter = reader._redis.scan_iter
    original_hgetall = reader._redis.hgetall
    original_hmget = reader._redis.hmget

    async def spy_scan(*args: object, **kwargs: object) -> object:
        scan_patterns.append(str(kwargs.get("match", "")))
        return await original_scan(*args, **kwargs)

    async def spy_scan_iter(*args: object, **kwargs: object):  # type: ignore[no-untyped-def]
        scan_patterns.append(str(kwargs.get("match", "")))
        async for item in original_scan_iter(*args, **kwargs):
            yield item

    async def spy_hgetall(key: str) -> object:
        hgetall_keys.append(key)
        return await original_hgetall(key)

    async def spy_hmget(key: str, *fields: object) -> object:
        hmget_keys.append(key)
        return await original_hmget(key, *fields)

    monkeypatch.setattr(reader._redis, "scan", spy_scan)
    monkeypatch.setattr(reader._redis, "scan_iter", spy_scan_iter)
    monkeypatch.setattr(reader._redis, "hgetall", spy_hgetall)
    monkeypatch.setattr(reader._redis, "hmget", spy_hmget)

    report = await reader.health_check()
    checks = {check.name: check for check in report.checks}
    assert not report.healthy
    assert checks["serializer_registry"].status == "error"
    assert "binary-json@7" in (checks["serializer_registry"].detail or "")
    assert checks["unrecoverable_errors"].status == "error"
    assert scan_patterns == []
    assert [k for k in hgetall_keys if ":message:" in k] == []
    assert 0 < len(hmget_keys) <= 5

    hmget_keys.clear()
    compatible_report = await compatible.health_check()
    compatible_checks = {check.name: check for check in compatible_report.checks}
    assert compatible_report.healthy
    assert compatible_checks["serializer_registry"].status == "ok"
    assert compatible_checks["legacy_serializer_identity"].status == "ok"
    assert scan_patterns == []
    assert [k for k in hgetall_keys if ":message:" in k] == []
    assert 0 < len(hmget_keys) <= 5


@pytest.mark.asyncio
async def test_redis_delete_queue_never_scans_namespace_dedup_keys(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    short = await broker.submit(
        queue="jobs",
        payload={"kind": "short"},
        dedup_scope="s",
        dedup_key="short",
        dedup_ttl=timedelta(milliseconds=20),
    )
    active = await broker.submit(
        queue="jobs",
        payload={"kind": "active"},
        dedup_scope="s",
        dedup_key="active",
        dedup_ttl=timedelta(minutes=5),
    )
    replaced = await broker.submit(
        queue="jobs",
        payload={"kind": "replaced"},
        dedup_scope="s",
        dedup_key="old-key",
        dedup_ttl=timedelta(minutes=5),
    )
    # Consume in FIFO order and reject the third message so we can test replay dedup replacement.
    d1 = await receive(broker)
    await d1.ack()
    d2 = await receive(broker)
    await d2.ack()
    d3 = await receive(broker)
    assert d3.message.id == replaced.message_id
    await d3.reject(reason="replace-dedup")
    await broker.admin.replay_dead_letter(
        "jobs",
        replaced.message_id,
        dedup_mode="replace",
        dedup_scope="s",
        dedup_key="new-key",
        dedup_ttl=timedelta(minutes=5),
    )

    other = await broker.submit(
        queue="other",
        payload={"kind": "other"},
        dedup_scope="s",
        dedup_key="other-key",
        dedup_ttl=timedelta(minutes=5),
    )

    await asyncio.sleep(0.04)
    await broker.cleanup("jobs")
    assert (
        await broker._redis.zcard(broker._queue_key("jobs", "dedup-index"))
    ) == 2

    scan_patterns: list[str] = []
    original_scan = broker._redis.scan
    original_scan_iter = broker._redis.scan_iter

    async def spy_scan(*args: object, **kwargs: object) -> object:
        scan_patterns.append(str(kwargs.get("match", "")))
        return await original_scan(*args, **kwargs)

    async def spy_scan_iter(*args: object, **kwargs: object):  # type: ignore[no-untyped-def]
        scan_patterns.append(str(kwargs.get("match", "")))
        async for item in original_scan_iter(*args, **kwargs):
            yield item

    monkeypatch.setattr(broker._redis, "scan", spy_scan)
    monkeypatch.setattr(broker._redis, "scan_iter", spy_scan_iter)

    deleted = await broker.admin.delete_queue("jobs")
    assert deleted == 3
    assert all("dedup" not in pattern for pattern in scan_patterns)
    assert await broker.inspect_message(short.message_id) is None
    assert await broker.inspect_message(active.message_id) is None
    assert await broker.inspect_message(replaced.message_id) is None
    assert await broker._redis.exists(broker._queue_key("jobs", "serializers")) == 0
    assert await broker._redis.exists(broker._queue_key("jobs", "dedup-index")) == 0
    assert [q.queue for q in (await broker.list_queues()).items] == ["other"]

    # Both active and replay-replaced dedup keys for deleted queue are cleared.
    assert (
        await broker.submit(
            queue="jobs",
            payload={"re": 1},
            dedup_scope="s",
            dedup_key="active",
            dedup_ttl=timedelta(minutes=5),
        )
    ).accepted
    assert (
        await broker.submit(
            queue="jobs",
            payload={"re": 2},
            dedup_scope="s",
            dedup_key="new-key",
            dedup_ttl=timedelta(minutes=5),
        )
    ).accepted

    # Other queue's message and dedup key are completely untouched.
    assert await broker.inspect_message(other.message_id) is not None
    dup_other = await broker.submit(
        queue="other",
        payload={"dup": True},
        dedup_scope="s",
        dedup_key="other-key",
        dedup_ttl=timedelta(minutes=5),
    )
    assert not dup_other.accepted and dup_other.existing_message_id == other.message_id


@pytest.mark.asyncio
async def test_redis_cancelled_and_cleanup_cancelled_consistency_repair(
    broker: RedisBroker,
) -> None:
    ttl_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        auto_cleanup=AutoCleanupConfig(cancelled_ttl=timedelta(seconds=60)),
    )
    cancelled = await ttl_broker.submit(queue="jobs", payload={"kind": "cancelled"})
    assert (await ttl_broker.cancel_message(cancelled.message_id, reason="stop")).cancelled
    assert (await ttl_broker.check_consistency("jobs")).consistent

    # 1. Missing cleanup:cancelled index
    cleanup_zset = ttl_broker._queue_key("jobs", "cleanup:cancelled")
    await ttl_broker._redis.zrem(cleanup_zset, cancelled.message_id)
    report_missing = await ttl_broker.check_consistency("jobs")
    assert ("missing_cleanup_cancelled_index", cancelled.message_id) in {
        (issue.name, issue.message_id) for issue in report_missing.issues
    }
    dry = await ttl_broker.repair_consistency("jobs")
    assert dry.dry_run and await ttl_broker._redis.zscore(cleanup_zset, cancelled.message_id) is None
    await ttl_broker.repair_consistency("jobs", dry_run=False)
    assert (await ttl_broker.check_consistency("jobs")).consistent

    # 2. Orphan stream entry, stale active fields, and orphan cleanup:cancelled index
    ready = await ttl_broker.submit(queue="jobs", payload={"kind": "ready"})
    await ttl_broker._redis.zadd(cleanup_zset, {ready.message_id: 1.0})
    await ttl_broker._redis.xadd(
        ttl_broker._queue_key("jobs", "stream"),
        {"message_id": cancelled.message_id, "envelope": "unused"},
    )
    await ttl_broker._redis.hset(
        ttl_broker._message_key("jobs", cancelled.message_id),
        mapping={"available_at": "123.0", "lease_until": "456.0", "delivery_id": "d-1"},
    )
    corrupted = await ttl_broker.check_consistency("jobs")
    issue_pairs = {(issue.name, issue.message_id) for issue in corrupted.issues}
    assert ("orphan_cleanup_cancelled_index", ready.message_id) in issue_pairs
    assert ("orphan_stream_entry", cancelled.message_id) in issue_pairs
    assert ("cancelled_with_active_state", cancelled.message_id) in issue_pairs

    await ttl_broker.repair_consistency("jobs", dry_run=False)
    assert (await ttl_broker.check_consistency("jobs")).consistent


@pytest.mark.asyncio
async def test_redis_claim_lua_guards_against_concurrent_pause_race(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    submitted = await broker.submit(queue="jobs", payload={"race": True})
    original_xreadgroup = broker._redis.xreadgroup

    async def pause_after_xreadgroup(*args: object, **kwargs: object) -> object:
        result = await original_xreadgroup(*args, **kwargs)
        await broker.pause_queue("jobs")
        return result

    monkeypatch.setattr(broker._redis, "xreadgroup", pause_after_xreadgroup)
    assert await broker._claim("jobs", "consumer-1", 30.0) is None
    monkeypatch.setattr(broker._redis, "xreadgroup", original_xreadgroup)

    assert (await broker.check_consistency("jobs")).consistent
    msg_fields = await broker._redis.hgetall(
        broker._message_key("jobs", submitted.message_id)
    )
    assert msg_fields["status"] == "ready"
    assert msg_fields["attempt"] == "0"

    await broker.resume_queue("jobs")
    delivery = await broker.consumer("jobs").__anext__()
    assert delivery.message.id == submitted.message_id
    assert delivery.attempt == 1
    assert await delivery.ack() is FinishOutcome.ACKED


@pytest.mark.asyncio
async def test_redis_priority_out_of_order_claim_keeps_stream_ready_one_to_one_and_handles_race(
    broker: RedisBroker, monkeypatch: pytest.MonkeyPatch
) -> None:
    low = await broker.submit(queue="jobs", payload={"tag": "low"}, priority=1)
    high = await broker.submit(queue="jobs", payload={"tag": "high"}, priority=10)

    # First claim drains high even though low entered stream earlier.
    consumer = broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=30.0, poll_interval=0.005)
    )
    first = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
    assert first.message.id == high.message_id
    assert first.message.priority == 10

    # While `high` is leased and `low` is ready: 1:1 stream <-> ready, zero PEL leak.
    stream_entries = await broker._redis.xrange(broker._queue_key("jobs", "stream"), "-", "+")
    assert len(stream_entries) == 1
    entry_id, entry_fields = stream_entries[0]
    assert entry_fields["message_id"] == low.message_id
    low_hash = await broker._redis.hgetall(broker._message_key("jobs", low.message_id))
    assert low_hash["status"] == "ready" and low_hash["entry_id"] == entry_id
    high_hash = await broker._redis.hgetall(broker._message_key("jobs", high.message_id))
    assert high_hash["status"] == "leased" and high_hash["entry_id"] == ""
    pending = await broker._redis.xpending(
        broker._queue_key("jobs", "stream"), broker._group_name()
    )
    assert int(pending["pending"]) == 0
    assert (await broker.check_consistency("jobs")).consistent

    # Inject a super-high message between ZRANGE and CLAIM to exercise Lua -3 race recovery.
    original_zrange = broker._redis.zrange
    injected = False

    async def inject_super_after_zrange(
        key: str, start: int, end: int, *args: object, **kwargs: object
    ) -> object:
        nonlocal injected
        res = await original_zrange(key, start, end, *args, **kwargs)
        if not injected and key == broker._queue_key("jobs", "priority") and start == 0 and end == 0:
            injected = True
            await broker.submit(queue="jobs", payload={"tag": "super"}, priority=100)
        return res

    monkeypatch.setattr(broker._redis, "zrange", inject_super_after_zrange)
    second = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
    monkeypatch.setattr(broker._redis, "zrange", original_zrange)
    assert second.message.payload["tag"] == "super"
    assert second.message.priority == 100

    third = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
    assert third.message.id == low.message_id

    for delivery in (first, second, third):
        assert await delivery.ack() is FinishOutcome.ACKED
    await consumer.close()
    assert (await broker.check_consistency("jobs")).consistent
    assert await broker._redis.xlen(broker._queue_key("jobs", "stream")) == 0
    assert await broker._redis.zcard(broker._queue_key("jobs", "priority")) == 0


@pytest.mark.asyncio
async def test_redis_priority_consistency_detects_and_repairs_priority_index_corruption(
    broker: RedisBroker,
) -> None:
    high = await broker.submit(queue="jobs", payload={"tag": "high"}, priority=12)
    low = await broker.submit(queue="jobs", payload={"tag": "low"}, priority=1)
    done = await broker.submit(queue="jobs", payload={"tag": "done"}, priority=20)
    consumer = broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.005)
    )
    d_done = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
    assert d_done.message.id == done.message_id
    await d_done.ack()
    await consumer.close()

    prio_key = broker._queue_key("jobs", "priority")
    high_member = await broker._redis.hget(
        broker._message_key("jobs", high.message_id), "priority_member"
    )
    assert high_member
    # 1. Missing priority index on ready message
    await broker._redis.zrem(prio_key, high_member)
    # 2. Stale priority index member on ready message
    low_member = await broker._redis.hget(
        broker._message_key("jobs", low.message_id), "priority_member"
    )
    assert low_member
    await broker._redis.zrem(prio_key, low_member)
    await broker._redis.zadd(prio_key, {f"stale:0:0:{low.message_id}": 0.0})
    # 3. Orphan priority index on acked message
    await broker._redis.zadd(prio_key, {f"b:0:0:{done.message_id}": 0.0})

    report = await broker.check_consistency("jobs")
    issues = {(i.name, i.message_id) for i in report.issues}
    assert ("missing_priority_index", high.message_id) in issues
    assert ("stale_priority_index", low.message_id) in issues
    assert ("orphan_priority_index", done.message_id) in issues

    await broker.repair_consistency("jobs", dry_run=False)
    assert (await broker.check_consistency("jobs")).consistent

    # Priority ordering works normally after repair.
    consumer2 = broker.consumer(
        "jobs", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.005)
    )
    c1 = await asyncio.wait_for(consumer2.__anext__(), timeout=2.0)
    c2 = await asyncio.wait_for(consumer2.__anext__(), timeout=2.0)
    assert (c1.message.id, c2.message.id) == (high.message_id, low.message_id)
    await c1.ack()
    await c2.ack()
    await consumer2.close()


@pytest.mark.asyncio
async def test_redis_priority_delete_queue_and_keyspace_migration(
    broker: RedisBroker,
) -> None:
    low = await broker.submit(queue="jobs", payload={"tag": "low"}, priority=-4)
    high = await broker.submit(queue="jobs", payload={"tag": "high"}, priority=14)
    report = await broker.migrate_keyspace(dry_run=False, target_version="3")
    assert report.migrated and not report.conflicts

    cluster_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        cluster_mode=True,
    )
    try:
        assert (await cluster_broker.check_consistency("jobs")).consistent
        assert (
            await broker._redis.zcard(cluster_broker._queue_key("jobs", "priority"))
            == 2
        )
        consumer = cluster_broker.consumer(
            "jobs", options=ConsumerOptions(lease_seconds=10.0, poll_interval=0.005)
        )
        first = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
        second = await asyncio.wait_for(consumer.__anext__(), timeout=2.0)
        assert (first.message.id, second.message.id) == (high.message_id, low.message_id)
        await first.ack()
        await second.ack()
        await consumer.close()

        await cluster_broker.submit(queue="jobs", payload={"tag": "drop"}, priority=3)
        prio_key = cluster_broker._queue_key("jobs", "priority")
        assert await broker._redis.exists(prio_key)
        await cluster_broker.admin.delete_queue("jobs")
        assert not await broker._redis.exists(prio_key)
    finally:
        await cluster_broker.close()
        leftover = [
            key
            async for key in broker._redis.scan_iter(
                match=f"{{{broker._namespace}:queue:*}}:*"
            )
        ]
        if leftover:
            await broker._redis.unlink(*leftover)


@pytest.mark.asyncio
async def test_redis_rate_limit_keyspace_migration_and_delete_queue_cleanup(
    broker: RedisBroker,
) -> None:
    rl_broker = RedisBroker(
        broker._redis,
        namespace=broker._namespace,
        pending_recovery_seconds=0.0,
        queues={"jobs": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=0.5, burst=1))},
    )
    try:
        await rl_broker.submit(queue="jobs", payload={"n": 1}, rate_limit_key="tenant")
        d1 = await asyncio.wait_for(rl_broker.consumer("jobs").__anext__(), timeout=2.0)
        await d1.ack()
        v2_rl_key = rl_broker._queue_key("jobs", "ratelimit")
        assert await broker._redis.hlen(v2_rl_key) == 1

        report = await rl_broker.migrate_keyspace(dry_run=False, target_version="3")
        assert v2_rl_key in report.migrated_keys and not report.conflicts

        cluster_rl = RedisBroker(
            broker._redis,
            namespace=broker._namespace,
            cluster_mode=True,
            pending_recovery_seconds=0.0,
            queues={
                "jobs": QueueConfig(rate_limit=RateLimitConfig(rate_per_second=0.5, burst=1))
            },
        )
        try:
            v3_rl_key = cluster_rl._queue_key("jobs", "ratelimit")
            assert await broker._redis.hlen(v3_rl_key) == 1
            assert not await broker._redis.exists(v2_rl_key)
            # Preserved bucket prevents immediate claim on same key after migration.
            await cluster_rl.submit(queue="jobs", payload={"n": 2}, rate_limit_key="tenant")
            assert await cluster_rl._claim("jobs", "c1", 10.0) is None
            await cluster_rl.admin.delete_queue("jobs")
            assert not await broker._redis.exists(v3_rl_key)
        finally:
            await cluster_rl.close()
    finally:
        await rl_broker.close()
        leftover = [
            key
            async for key in broker._redis.scan_iter(
                match=f"{{{broker._namespace}:queue:*}}:*"
            )
        ]
        if leftover:
            await broker._redis.unlink(*leftover)
