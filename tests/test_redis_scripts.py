"""Redis Lua 文本及 Python ``EVAL`` 调用参数契约。"""

from datetime import datetime, timezone

import pytest

from taskqx.broker.redis_calls import (
    RedisScriptCall,
    batch_submit_call,
    cancel_message_call,
    claim_call,
    cleanup_acked_batch_call,
    cleanup_acked_call,
    cleanup_terminal_call,
    delete_audit_batch_call,
    due_delayed_batch_call,
    due_delayed_call,
    expire_batch_call,
    expire_call,
    extend_lease_call,
    finish_call,
    pel_recover_batch_call,
    pel_recover_call,
    priority_message_id,
    priority_sort_key,
    reclaim_lease_batch_call,
    reclaim_lease_call,
    redis_cluster_slot,
    replay_dead_letter_call,
    replay_expired_call,
    set_queue_paused_call,
    submit_call,
)
from taskqx.broker.redis_scripts import (
    BATCH_SUBMIT,
    CANCEL_MESSAGE,
    CLAIM,
    CLEANUP_ACKED,
    CLEANUP_ACKED_BATCH,
    CLEANUP_TERMINAL,
    DELETE_AUDIT_BATCH,
    DUE_DELAYED,
    DUE_DELAYED_BATCH,
    EXPIRE,
    EXPIRE_BATCH,
    EXTEND_LEASE,
    FINISH,
    PEL_RECOVER,
    PEL_RECOVER_BATCH,
    RECLAIM_LEASE,
    RECLAIM_LEASE_BATCH,
    REPLAY_DEAD_LETTER,
    REPLAY_EXPIRED,
    SET_QUEUE_PAUSED,
    SUBMIT,
)
from taskqx.errors import UnsupportedCapabilityError
from taskqx.submission.base import PreparedSubmission
from taskqx.types import MessageStatus


class _Keyspace:
    def _message_key(self, queue: str, message_id: str) -> str:
        return f"ns:queue:{queue}:message:{message_id}"

    def _queue_key(self, queue: str, kind: str) -> str:
        return f"ns:queue:{queue}:{kind}"

    def _message_index_key(self) -> str:
        return "ns:message-index"

    def _group_name(self) -> str:
        return "taskqx"


def _submission(message_id: str = "m1") -> PreparedSubmission:
    return PreparedSubmission(
        "m1" if message_id == "m1" else message_id,
        "jobs",
        b"envelope",
        "ready",
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        123_000,
        "scope",
        "key",
        45_000,
        3,
        "json",
        "1",
        None,
        "workflow",
        "parent",
    )


def test_script_call_passes_the_exact_eval_boundary() -> None:
    call = RedisScriptCall("return 1", ("key",), ("arg",))

    class Redis:
        def __init__(self) -> None:
            self.values: tuple[object, ...] | None = None

        async def eval(self, *values: object) -> int:
            self.values = values
            return 1

    import asyncio

    redis = Redis()
    assert asyncio.run(call.execute(redis)) == 1
    assert redis.values == ("return 1", 1, "key", "arg")


def test_script_call_caches_sha1_uses_evalsha_and_reloads_on_noscript() -> None:
    import asyncio
    import hashlib

    import pytest

    script = "return KEYS[1]"
    expected_sha = hashlib.sha1(script.encode("utf-8")).hexdigest()
    call = RedisScriptCall(script, ("k1",), ("a1",))

    class CachingRedis:
        def __init__(self) -> None:
            self.loaded: dict[str, str] = {}
            self.events: list[tuple[str, object]] = []

        async def eval(self, *_values: object) -> str:
            raise AssertionError("eval must not be used when evalsha/script_load exist")

        async def script_load(self, body: str) -> str:
            sha = hashlib.sha1(body.encode("utf-8")).hexdigest()
            self.loaded[sha] = body
            self.events.append(("script_load", sha))
            return sha

        async def evalsha(self, sha: str, numkeys: int, *items: object) -> str:
            self.events.append(("evalsha", (sha, numkeys, items)))
            if sha not in self.loaded:
                raise RuntimeError("NOSCRIPT No matching script. Please use EVAL.")
            return f"ok:{items[0]}:{items[1]}"

    async def exercise() -> None:
        redis = CachingRedis()
        assert await call.execute(redis) == "ok:k1:a1"
        assert redis.events == [
            ("evalsha", (expected_sha, 1, ("k1", "a1"))),
            ("script_load", expected_sha),
            ("evalsha", (expected_sha, 1, ("k1", "a1"))),
        ]

        redis.events.clear()
        assert await call.execute(redis) == "ok:k1:a1"
        assert redis.events == [("evalsha", (expected_sha, 1, ("k1", "a1")))]

        # Simulate SCRIPT FLUSH on Redis server -> automatic reload via SCRIPT LOAD.
        redis.loaded.clear()
        redis.events.clear()
        assert await call.execute(redis) == "ok:k1:a1"
        assert redis.events == [
            ("evalsha", (expected_sha, 1, ("k1", "a1"))),
            ("script_load", expected_sha),
            ("evalsha", (expected_sha, 1, ("k1", "a1"))),
        ]

        # Non-NOSCRIPT errors must propagate directly without calling script_load.
        class BrokenEvalshaRedis(CachingRedis):
            async def evalsha(self, sha: str, numkeys: int, *items: object) -> str:
                raise ConnectionError("network drop")

        with pytest.raises(ConnectionError, match="network drop"):
            await call.execute(BrokenEvalshaRedis())

    asyncio.run(exercise())


def test_priority_sort_key_orders_arbitrary_integers_desc_then_fifo() -> None:
    t1 = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    t2 = datetime(2026, 1, 2, 3, 4, 6, tzinfo=timezone.utc)
    ordered = [
        priority_sort_key(10**18, t2),
        priority_sort_key(10, t1),
        priority_sort_key(10, t2),
        priority_sort_key(1, t1),
        priority_sort_key(0, t1),
        priority_sort_key(0, t2),
        priority_sort_key(-1, t1),
        priority_sort_key(-10, t1),
        priority_sort_key(-(10**18), t1),
    ]
    assert ordered == sorted(ordered)
    assert len({*ordered}) == len(ordered)
    member = f"{priority_sort_key(5, t1)}:0000000000000001:msg:with:colon"
    assert priority_message_id(member) == "msg:with:colon"


def test_submission_call_layouts_match_lua_keys_and_argv() -> None:
    backend, submission = _Keyspace(), _submission()
    single = submit_call(backend, submission, "dedup")
    assert single.script == SUBMIT
    assert single.keys == (
        "dedup",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:stream",
        "ns:queue:jobs:expiry",
        "ns:queue:jobs:eq",
        "ns:queue:jobs:stats",
        "ns:queue:jobs:ready",
        "ns:queue:jobs:delayed",
        "ns:queue:jobs:priority",
        "ns:queue:jobs:meta",
    )
    assert single.args == (
        "dedup",
        "m1",
        "45000",
        "ZW52ZWxvcGU=",
        "jobs",
        "ready",
        "3",
        "1767323045.0",
        "123.0",
        "json",
        "1",
        "1767323045.0",
        "0",
        "workflow",
        "parent",
        "0",
        "0",
        priority_sort_key(0, submission.created_at),
        "",
    )
    batch = batch_submit_call(backend, [submission, _submission("m2")], ["dedup", ""])
    assert batch.script == BATCH_SUBMIT
    assert len(batch.keys) == 20 and batch.keys[:10] == single.keys
    assert batch.args[:20] == ("2", *single.args)
    assert batch.args[20] == "" and batch.args[21] == "m2"


def test_delivery_and_maintenance_call_layouts_match_lua() -> None:
    backend = _Keyspace()
    claim = claim_call(
        backend,
        queue="jobs",
        message_id="m1",
        now=10,
        consumer_id="c",
        delivery_id="d",
        token="t",
        lease_until=20,
        entry_id="1-0",
        expired_cleanup_ttl=60.0,
        trigger_message_id="m0",
    )
    assert claim.script == CLAIM
    assert claim.keys == (
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:leases",
        "ns:queue:jobs:eq",
        "ns:queue:jobs:expiry",
        "ns:queue:jobs:stream",
        "ns:queue:jobs:ready",
        "ns:queue:jobs:cleanup:expired",
        "ns:queue:jobs:meta",
        "ns:queue:jobs:message:m0",
        "ns:queue:jobs:priority",
        "ns:queue:jobs:delayed",
        "ns:queue:jobs:ratelimit",
    )
    assert claim.args == (
        "10",
        "m1",
        "c",
        "d",
        "t",
        "20",
        "taskqx",
        "1-0",
        "60.0",
        "m0",
        "0",
        "0",
        "0",
        "0.02",
    )
    finish = finish_call(
        backend,
        queue="jobs",
        message_id="m1",
        action="retry",
        delivery_id="d",
        token="t",
        now=10,
        reason="error",
        error_type="ValueError",
        retry_available_at=20,
        max_attempts=3,
        ack_tombstone_ttl=300,
        acked_cleanup_ttl=3600.0,
        expired_cleanup_ttl=600.0,
        dead_lettered_cleanup_ttl=-1.0,
    )
    assert finish.script == FINISH and len(finish.keys) == 15
    assert (
        finish.keys[0] == "ns:queue:jobs:message:m1"
        and finish.keys[9] == "ns:queue:jobs:retention"
        and finish.keys[10] == "ns:queue:jobs:cleanup:acked"
        and finish.keys[13] == "ns:queue:jobs:priority"
        and finish.keys[-1] == "ns:message-index"
    )
    assert finish.args == (
        "retry",
        "d",
        "t",
        "10",
        "m1",
        "error",
        "ValueError",
        "taskqx",
        "20",
        "3",
        "300",
        "3600.0",
        "600.0",
        "-1.0",
    )
    extend = extend_lease_call(
        backend,
        queue="jobs",
        message_id="m1",
        delivery_id="d",
        token="t",
        lease_until=20,
    )
    assert extend.script == EXTEND_LEASE and extend.args == (
        "d",
        "t",
        "20",
        "m1",
        "taskqx",
        "-1.0",
    )
    assert pel_recover_call(
        backend, queue="jobs", message_id="m1", entry_id="1-0"
    ).args == ("taskqx", "1-0", "m1")
    assert (
        due_delayed_call(backend, queue="jobs", message_id="m1", now=10).script
        == DUE_DELAYED
    )
    assert expire_call(backend, queue="jobs", message_id="m1", now=10).args == (
        "10",
        "taskqx",
        "m1",
        "-1.0",
    )
    assert (
        reclaim_lease_call(backend, queue="jobs", message_id="m1", now=10).script
        == RECLAIM_LEASE
    )
    cleanup = cleanup_acked_call(backend, queue="jobs", message_id="m1", now=10)
    assert cleanup.script == CLEANUP_ACKED
    assert cleanup.keys == ("ns:queue:jobs:message:m1", "ns:queue:jobs:retention")
    assert cleanup.args == ("10", "m1")

    batch_cleanup = cleanup_terminal_call(
        backend,
        queue="jobs",
        status=MessageStatus.DEAD_LETTERED,
        message_ids=("m1", "m2"),
        now=100,
    )
    assert batch_cleanup.script == CLEANUP_TERMINAL
    assert batch_cleanup.keys == (
        "ns:queue:jobs:cleanup:dead_lettered",
        "ns:queue:jobs:retention",
        "ns:queue:jobs:dlq",
        "ns:message-index",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert batch_cleanup.args == ("100", "dead_lettered", "m1", "m2")

    ack_cleanup = cleanup_terminal_call(
        backend,
        queue="jobs",
        status=MessageStatus.ACKED,
        message_ids=("m1",),
        now=100,
    )
    assert ack_cleanup.keys[2] == ""
    assert ack_cleanup.args == ("100", "acked", "m1")


def test_replay_call_layouts_preserve_dedup_key_positions() -> None:
    backend = _Keyspace()
    dlq = replay_dead_letter_call(
        backend,
        source_queue="jobs",
        target_queue="repairs",
        message_id="m1",
        envelope="encoded",
        attempt="0",
        expires_at=0,
        now=10,
        old_dedup_key="old",
        new_dedup_key="new",
        keep=False,
        replacement_ttl=60,
    )
    assert dlq.script == REPLAY_DEAD_LETTER
    assert dlq.keys == (
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:dlq",
        "ns:queue:repairs:stream",
        "ns:queue:repairs:expiry",
        "ns:queue:repairs:ready",
        "old",
        "new",
        "ns:queue:repairs:message:m1",
        "ns:message-index",
        "ns:queue:jobs:cleanup:dead_lettered",
        "ns:queue:repairs:priority",
        "ns:queue:repairs:meta",
    )
    assert dlq.args[:8] == ("m1", "encoded", "repairs", "0", "0", "10", "0", "60")
    assert len(dlq.args) == 10
    eq = replay_expired_call(
        backend,
        source_queue="jobs",
        target_queue="repairs",
        message_id="m1",
        envelope="encoded",
        expires_at=0,
        now=10,
        old_dedup_key="old",
        new_dedup_key="new",
        keep=True,
        replacement_ttl=60,
    )
    assert eq.script == REPLAY_EXPIRED and eq.keys[1] == "ns:queue:jobs:eq"
    assert eq.keys[-5:] == (
        "ns:queue:repairs:message:m1",
        "ns:message-index",
        "ns:queue:jobs:cleanup:expired",
        "ns:queue:repairs:priority",
        "ns:queue:repairs:meta",
    )
    assert eq.args[:7] == ("m1", "encoded", "0", "10", "1", "60", "repairs")
    assert len(eq.args) == 9


def test_batch_submit_script_keeps_ten_keys_and_nineteen_args_per_item() -> None:
    assert "index * 10" in BATCH_SUBMIT
    assert "index * 19" in BATCH_SUBMIT
    assert "return output" in BATCH_SUBMIT


def test_replay_scripts_keep_dedup_keyspace_and_index_contracts() -> None:
    assert "KEYS[7]" in REPLAY_DEAD_LETTER
    assert "KEYS[8]" in REPLAY_DEAD_LETTER and "KEYS[9]" in REPLAY_DEAD_LETTER
    assert "HGETALL" in REPLAY_DEAD_LETTER and "HSET" in REPLAY_DEAD_LETTER
    assert "LREM" in REPLAY_DEAD_LETTER and "XADD" in REPLAY_DEAD_LETTER
    assert "KEYS[7]" in REPLAY_EXPIRED
    assert "KEYS[8]" in REPLAY_EXPIRED and "KEYS[9]" in REPLAY_EXPIRED
    assert "expires_at" in REPLAY_EXPIRED


def test_pel_recovery_script_moves_pending_entry_atomically() -> None:
    assert "XACK" in PEL_RECOVER and "XDEL" in PEL_RECOVER and "XADD" in PEL_RECOVER
    assert "reclaimed_total" in PEL_RECOVER


def test_delivery_and_maintenance_scripts_keep_transition_contracts() -> None:
    assert "lease_token" in CLAIM and "attempt" in CLAIM
    assert "last_delivery_id" in FINISH and "dead_lettered_total" in FINISH
    assert "TIME" in EXTEND_LEASE and "lease_until" in EXTEND_LEASE
    assert "delayed" in DUE_DELAYED and "XADD" in DUE_DELAYED
    assert "status_at_expiry" in EXPIRE
    assert "lease_timeout" in RECLAIM_LEASE and "reclaimed_total" in RECLAIM_LEASE
    assert "status ~= 'acked'" in CLEANUP_ACKED
    assert "retention_until" in FINISH and "serializer_version" in SUBMIT
    assert "UNLINK" in CLEANUP_TERMINAL and "HDEL" in CLEANUP_TERMINAL
    assert "LREM" in CLEANUP_TERMINAL and "ZREM" in CLEANUP_TERMINAL
    assert "cleanup_at" in CLEANUP_TERMINAL and "status ~= expected" in CLEANUP_TERMINAL


def test_batch_maintenance_call_layouts_and_lua_contracts() -> None:
    backend = _Keyspace()

    due_batch = due_delayed_batch_call(
        backend,
        queue="jobs",
        message_ids=("m1", "m2"),
        now=100,
        expired_cleanup_ttl=60.0,
    )
    assert due_batch.script == DUE_DELAYED_BATCH
    assert due_batch.keys == (
        "ns:queue:jobs:delayed",
        "ns:queue:jobs:ready",
        "ns:queue:jobs:stream",
        "ns:queue:jobs:eq",
        "ns:queue:jobs:expiry",
        "ns:queue:jobs:cleanup:expired",
        "ns:queue:jobs:priority",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert due_batch.args == ("100", "60.0", "m1", "m2")
    assert "KEYS[7 + i]" in DUE_DELAYED_BATCH and "ARGV[2 + i]" in DUE_DELAYED_BATCH
    assert "return output" in DUE_DELAYED_BATCH

    exp_batch = expire_batch_call(
        backend,
        queue="jobs",
        message_ids=("m1", "m2"),
        now=100,
        expired_cleanup_ttl=60.0,
    )
    assert exp_batch.script == EXPIRE_BATCH
    assert exp_batch.keys == (
        "ns:queue:jobs:leases",
        "ns:queue:jobs:expiry",
        "ns:queue:jobs:stream",
        "ns:queue:jobs:eq",
        "ns:queue:jobs:ready",
        "ns:queue:jobs:delayed",
        "ns:queue:jobs:cleanup:expired",
        "ns:queue:jobs:priority",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert exp_batch.args == ("100", "taskqx", "60.0", "m1", "m2")
    assert "KEYS[8 + i]" in EXPIRE_BATCH and "ARGV[3 + i]" in EXPIRE_BATCH
    assert "return output" in EXPIRE_BATCH

    reclaim_batch = reclaim_lease_batch_call(
        backend,
        queue="jobs",
        message_ids=("m1", "m2"),
        now=100,
        expired_cleanup_ttl=60.0,
        dead_lettered_cleanup_ttl=120.0,
    )
    assert reclaim_batch.script == RECLAIM_LEASE_BATCH
    assert reclaim_batch.keys == (
        "ns:queue:jobs:leases",
        "ns:queue:jobs:expiry",
        "ns:queue:jobs:stream",
        "ns:queue:jobs:dlq",
        "ns:queue:jobs:stats",
        "ns:queue:jobs:eq",
        "ns:queue:jobs:ready",
        "ns:queue:jobs:cleanup:expired",
        "ns:queue:jobs:cleanup:dead_lettered",
        "ns:queue:jobs:priority",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert reclaim_batch.args == ("100", "taskqx", "60.0", "120.0", "m1", "m2")
    assert "KEYS[10 + i]" in RECLAIM_LEASE_BATCH and "ARGV[4 + i]" in RECLAIM_LEASE_BATCH
    assert "return output" in RECLAIM_LEASE_BATCH

    acked_batch = cleanup_acked_batch_call(
        backend,
        queue="jobs",
        message_ids=("m1", "m2"),
        now=100,
    )
    assert acked_batch.script == CLEANUP_ACKED_BATCH
    assert acked_batch.keys == (
        "ns:queue:jobs:retention",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert acked_batch.args == ("100", "m1", "m2")
    assert "KEYS[1 + i]" in CLEANUP_ACKED_BATCH and "ARGV[1 + i]" in CLEANUP_ACKED_BATCH

    pel_batch = pel_recover_batch_call(
        backend,
        queue="jobs",
        entries=(("1-0", "m1"), ("2-0", "m2")),
    )
    assert pel_batch.script == PEL_RECOVER_BATCH
    assert pel_batch.keys == (
        "ns:queue:jobs:stream",
        "ns:queue:jobs:stats",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert pel_batch.args == ("taskqx", "1-0", "m1", "2-0", "m2")
    assert "KEYS[2 + i]" in PEL_RECOVER_BATCH and "ARGV[2 * i]" in PEL_RECOVER_BATCH


def test_cancel_message_call_layout_and_script_contract() -> None:
    backend = _Keyspace()
    cancel = cancel_message_call(
        backend,
        queue="jobs",
        message_id="m1",
        now=100,
        reason="abort",
        cancelled_cleanup_ttl=30.0,
    )
    assert cancel.script == CANCEL_MESSAGE
    assert cancel.keys == (
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:stream",
        "ns:queue:jobs:ready",
        "ns:queue:jobs:delayed",
        "ns:queue:jobs:expiry",
        "ns:queue:jobs:cleanup:cancelled",
        "ns:queue:jobs:priority",
    )
    assert cancel.args == ("m1", "taskqx", "100", "abort", "30.0")
    assert all(key.startswith("ns:queue:jobs:") for key in cancel.keys)
    assert "status ~= 'ready' and status ~= 'delayed'" in CANCEL_MESSAGE
    assert "XACK" in CANCEL_MESSAGE and "XDEL" in CANCEL_MESSAGE
    assert "cleanup_at" in CANCEL_MESSAGE

    cancelled_cleanup = cleanup_terminal_call(
        backend,
        queue="jobs",
        status=MessageStatus.CANCELLED,
        message_ids=("m1",),
        now=130,
    )
    assert cancelled_cleanup.keys[0] == "ns:queue:jobs:cleanup:cancelled"
    assert cancelled_cleanup.keys[2] == ""
    assert cancelled_cleanup.args == ("130", "cancelled", "m1")


def test_delete_audit_batch_call_layout_and_script_contract() -> None:
    backend = _Keyspace()
    dlq_call = delete_audit_batch_call(
        backend,
        queue="jobs",
        status=MessageStatus.DEAD_LETTERED,
        message_ids=("m1", "m2"),
    )
    assert dlq_call.script == DELETE_AUDIT_BATCH
    assert dlq_call.keys == (
        "ns:queue:jobs:dlq",
        "ns:queue:jobs:cleanup:dead_lettered",
        "ns:queue:jobs:retention",
        "ns:message-index",
        "ns:queue:jobs:message:m1",
        "ns:queue:jobs:message:m2",
    )
    assert dlq_call.args == ("dead_lettered", "m1", "m2")

    eq_call = delete_audit_batch_call(
        backend,
        queue="jobs",
        status=MessageStatus.EXPIRED,
        message_ids=("m3",),
    )
    assert eq_call.keys == (
        "ns:queue:jobs:eq",
        "ns:queue:jobs:cleanup:expired",
        "ns:queue:jobs:retention",
        "ns:message-index",
        "ns:queue:jobs:message:m3",
    )
    assert eq_call.args == ("expired", "m3")
    assert "LREM" in DELETE_AUDIT_BATCH and "UNLINK" in DELETE_AUDIT_BATCH
    assert "HDEL" in DELETE_AUDIT_BATCH and "ZREM" in DELETE_AUDIT_BATCH


def test_set_queue_paused_call_layout_and_script_contract() -> None:
    backend = _Keyspace()
    pause_call = set_queue_paused_call(
        backend, queue="jobs", paused=True, updated_at=100.5
    )
    assert pause_call.script == SET_QUEUE_PAUSED
    assert pause_call.keys == ("ns:queue:jobs:meta",)
    assert pause_call.args == ("1", "100.5")

    resume_call = set_queue_paused_call(
        backend, queue="jobs", paused=False, updated_at=200.5
    )
    assert resume_call.keys == ("ns:queue:jobs:meta",)
    assert resume_call.args == ("0", "200.5")
    assert "HGET" in SET_QUEUE_PAUSED and "HSET" in SET_QUEUE_PAUSED


class _ClusterKeyspace:
    _cluster_mode = True

    def _tag(self, queue: str) -> str:
        return f"{{ns:queue:{queue}}}"

    def _message_key(self, queue: str, message_id: str) -> str:
        return f"{self._tag(queue)}:message:{message_id}"

    def _queue_key(self, queue: str, kind: str) -> str:
        return f"{self._tag(queue)}:{kind}"

    def _dedup_key(self, scope: str, key: str, *, queue: str) -> str:
        return f"{self._tag(queue)}:dedup:{scope}:{key}"

    def _message_index_key(self) -> str:
        return "ns:message-index"

    def _group_name(self) -> str:
        return "taskqx"


def _cluster_submission(queue: str, message_id: str) -> PreparedSubmission:
    return PreparedSubmission(
        message_id,
        queue,
        b"envelope",
        "ready",
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        123_000,
        "scope",
        "key",
        45_000,
        3,
        "json",
        "1",
        None,
        "workflow",
        "parent",
    )


def test_redis_cluster_slot_matches_crc16_vectors() -> None:
    # Official Redis Cluster / CRC16-CCITT XModem vectors.
    assert redis_cluster_slot("") == 0
    assert redis_cluster_slot("123456789") == 0x31C3 % 16384
    assert redis_cluster_slot("{123456789}:suffix") == 0x31C3 % 16384
    assert redis_cluster_slot("prefix:{ns:queue:jobs}:message:m1") == redis_cluster_slot(
        "ns:queue:jobs"
    )
    assert redis_cluster_slot("{}non-empty") == redis_cluster_slot("{}non-empty")
    assert redis_cluster_slot("{{nested}") == redis_cluster_slot("{nested")


@pytest.mark.parametrize("queue", ("jobs", "billing:events", "q-alpha"))
def test_every_cluster_single_queue_script_call_maps_all_keys_to_one_slot(
    queue: str,
) -> None:
    backend = _ClusterKeyspace()
    expected_slot = redis_cluster_slot(f"ns:queue:{queue}")
    assert 0 <= expected_slot < 16384

    sub = _cluster_submission(queue, "m1")
    sub2 = _cluster_submission(queue, "m2")
    dedup = backend._dedup_key("scope", "key", queue=queue)

    calls: list[RedisScriptCall] = [
        submit_call(backend, sub, dedup),
        submit_call(backend, sub, ""),
        batch_submit_call(backend, [sub, sub2], [dedup, ""]),
        claim_call(
            backend,
            queue=queue,
            message_id="m1",
            now=10.0,
            consumer_id="c1",
            delivery_id="d1",
            token="t1",
            lease_until=20.0,
            entry_id="1-0",
            expired_cleanup_ttl=60.0,
            trigger_message_id="m0",
            max_concurrency=4,
            rate_per_second=10.0,
            burst=2,
        ),
        finish_call(
            backend,
            queue=queue,
            message_id="m1",
            action="ack",
            delivery_id="d1",
            token="t1",
            now=10.0,
            reason="",
            error_type="",
            retry_available_at=None,
            max_attempts=3,
            ack_tombstone_ttl=300.0,
            acked_cleanup_ttl=0.0,
            expired_cleanup_ttl=60.0,
            dead_lettered_cleanup_ttl=60.0,
        ),
        finish_call(
            backend,
            queue=queue,
            message_id="m1",
            action="retry",
            delivery_id="d1",
            token="t1",
            now=10.0,
            reason="err",
            error_type="RetryableError",
            retry_available_at=20.0,
            max_attempts=3,
            ack_tombstone_ttl=300.0,
        ),
        extend_lease_call(
            backend,
            queue=queue,
            message_id="m1",
            delivery_id="d1",
            token="t1",
            lease_until=30.0,
            expired_cleanup_ttl=60.0,
        ),
        pel_recover_call(backend, queue=queue, message_id="m1", entry_id="1-0"),
        pel_recover_batch_call(
            backend, queue=queue, entries=(("1-0", "m1"), ("2-0", "m2"))
        ),
        due_delayed_call(
            backend, queue=queue, message_id="m1", now=10.0, expired_cleanup_ttl=60.0
        ),
        due_delayed_batch_call(
            backend,
            queue=queue,
            message_ids=("m1", "m2"),
            now=10.0,
            expired_cleanup_ttl=60.0,
        ),
        expire_call(
            backend, queue=queue, message_id="m1", now=10.0, expired_cleanup_ttl=60.0
        ),
        expire_batch_call(
            backend,
            queue=queue,
            message_ids=("m1", "m2"),
            now=10.0,
            expired_cleanup_ttl=60.0,
        ),
        reclaim_lease_call(
            backend,
            queue=queue,
            message_id="m1",
            now=10.0,
            expired_cleanup_ttl=60.0,
            dead_lettered_cleanup_ttl=60.0,
        ),
        reclaim_lease_batch_call(
            backend,
            queue=queue,
            message_ids=("m1", "m2"),
            now=10.0,
            expired_cleanup_ttl=60.0,
            dead_lettered_cleanup_ttl=60.0,
        ),
        cleanup_acked_call(backend, queue=queue, message_id="m1", now=10.0),
        cleanup_acked_batch_call(
            backend, queue=queue, message_ids=("m1", "m2"), now=10.0
        ),
        *(
            cleanup_terminal_call(
                backend,
                queue=queue,
                status=status,
                message_ids=("m1", "m2"),
                now=100.0,
            )
            for status in (
                MessageStatus.ACKED,
                MessageStatus.EXPIRED,
                MessageStatus.DEAD_LETTERED,
                MessageStatus.CANCELLED,
            )
        ),
        replay_dead_letter_call(
            backend,
            source_queue=queue,
            target_queue=queue,
            message_id="m1",
            envelope="enc",
            attempt="0",
            expires_at=0,
            now=10.0,
            old_dedup_key="",
            new_dedup_key="",
            keep=False,
            replacement_ttl=0,
        ),
        replay_dead_letter_call(
            backend,
            source_queue=queue,
            target_queue=queue,
            message_id="m1",
            envelope="enc",
            attempt="0",
            expires_at=0,
            now=10.0,
            old_dedup_key=dedup,
            new_dedup_key=backend._dedup_key("s2", "k2", queue=queue),
            keep=False,
            replacement_ttl=60_000,
        ),
        replay_expired_call(
            backend,
            source_queue=queue,
            target_queue=queue,
            message_id="m1",
            envelope="enc",
            expires_at=0,
            now=10.0,
            old_dedup_key="",
            new_dedup_key="",
            keep=True,
            replacement_ttl=0,
        ),
        replay_expired_call(
            backend,
            source_queue=queue,
            target_queue=queue,
            message_id="m1",
            envelope="enc",
            expires_at=0,
            now=10.0,
            old_dedup_key=dedup,
            new_dedup_key=backend._dedup_key("s2", "k2", queue=queue),
            keep=False,
            replacement_ttl=60_000,
        ),
        cancel_message_call(
            backend,
            queue=queue,
            message_id="m1",
            now=10.0,
            reason="abort",
            cancelled_cleanup_ttl=30.0,
        ),
        delete_audit_batch_call(
            backend,
            queue=queue,
            status=MessageStatus.DEAD_LETTERED,
            message_ids=("m1", "m2"),
        ),
        delete_audit_batch_call(
            backend,
            queue=queue,
            status=MessageStatus.EXPIRED,
            message_ids=("m1",),
        ),
        set_queue_paused_call(
            backend,
            queue=queue,
            paused=True,
            updated_at=10.0,
        ),
    ]

    for call in calls:
        assert call.keys, f"script call must pass KEYS: {call.script[:40]}"
        assert "" not in call.keys, f"empty key hashes to slot 0: {call.keys}"
        assert backend._message_index_key() not in call.keys, (
            f"global message-index must not mix into single-slot Cluster script: {call.keys}"
        )
        slots = {redis_cluster_slot(key) for key in call.keys}
        assert slots == {expected_slot}, (
            f"CROSSSLOT risk for keys={call.keys}: slots={slots} expected={expected_slot}"
        )


def test_cluster_script_builders_reject_cross_queue_atomic_calls() -> None:
    backend = _ClusterKeyspace()
    with pytest.raises(UnsupportedCapabilityError, match="Cluster"):
        batch_submit_call(
            backend,
            [_cluster_submission("q1", "m1"), _cluster_submission("q2", "m2")],
            ["", ""],
        )
    with pytest.raises(UnsupportedCapabilityError, match="Cluster"):
        replay_dead_letter_call(
            backend,
            source_queue="q1",
            target_queue="q2",
            message_id="m1",
            envelope="enc",
            attempt="0",
            expires_at=0,
            now=10.0,
            old_dedup_key="",
            new_dedup_key="",
            keep=True,
            replacement_ttl=0,
        )
    with pytest.raises(UnsupportedCapabilityError, match="Cluster"):
        replay_expired_call(
            backend,
            source_queue="q1",
            target_queue="q2",
            message_id="m1",
            envelope="enc",
            expires_at=0,
            now=10.0,
            old_dedup_key="",
            new_dedup_key="",
            keep=True,
            replacement_ttl=0,
        )
