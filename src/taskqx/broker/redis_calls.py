"""Typed Redis Lua invocation layouts.

Keeping these builders beside the scripts makes the Python/Lua boundary explicit:
every ``KEYS[n]`` and ``ARGV[n]`` position is constructed in one place and can
be asserted without a Redis server.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol
from weakref import WeakKeyDictionary

from ..errors import UnsupportedCapabilityError
from ..submission.base import PreparedSubmission
from ..types import MessageStatus
from ._time import timestamp as _timestamp
from .redis_scripts import (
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

_SCRIPT_SHA1: dict[str, str] = {}
_CLIENT_SCRIPT_SHAS: WeakKeyDictionary[Any, dict[str, str]] = WeakKeyDictionary()


def _script_sha1(script: str) -> str:
    sha = _SCRIPT_SHA1.get(script)
    if sha is None:
        sha = hashlib.sha1(script.encode("utf-8")).hexdigest()
        _SCRIPT_SHA1[script] = sha
    return sha


def _is_noscript_error(exc: BaseException) -> bool:
    if any("NOSCRIPT" in cls.__name__.upper() for cls in type(exc).__mro__):
        return True
    message = str(exc).upper()
    return "NOSCRIPT" in message or "NO MATCHING SCRIPT" in message


def is_nogroup_error(exc: BaseException) -> bool:
    """Return True when a Redis error indicates a missing Stream or Consumer Group."""
    if any("NOGROUP" in cls.__name__.upper() for cls in type(exc).__mro__):
        return True
    return "NOGROUP" in str(exc).upper()


@dataclass(frozen=True, slots=True)
class RedisScriptCall:
    """A fully specified Lua invocation executed via ``EVALSHA`` with ``EVAL`` fallback."""

    script: str
    keys: tuple[str, ...]
    args: tuple[str, ...]

    def _cached_sha(self, redis: Any) -> str:
        try:
            client_shas = _CLIENT_SCRIPT_SHAS.get(redis)
        except TypeError:
            client_shas = None
        if client_shas is not None and self.script in client_shas:
            return client_shas[self.script]
        return _script_sha1(self.script)

    def _store_client_sha(self, redis: Any, sha: str) -> None:
        try:
            client_shas = _CLIENT_SCRIPT_SHAS.get(redis)
            if client_shas is None:
                client_shas = {}
                _CLIENT_SCRIPT_SHAS[redis] = client_shas
            client_shas[self.script] = sha
        except TypeError:
            pass

    async def execute(self, redis: Any) -> Any:
        evalsha = getattr(redis, "evalsha", None)
        script_load = getattr(redis, "script_load", None)
        if not callable(evalsha) or not callable(script_load):
            return await redis.eval(self.script, len(self.keys), *self.keys, *self.args)
        sha = self._cached_sha(redis)
        try:
            return await evalsha(sha, len(self.keys), *self.keys, *self.args)
        except Exception as exc:
            if not _is_noscript_error(exc):
                raise
            loaded = await script_load(self.script)
            if loaded is not None:
                loaded_sha = loaded.decode() if isinstance(loaded, bytes) else str(loaded)
                if loaded_sha:
                    sha = loaded_sha
                    if sha != _script_sha1(self.script):
                        self._store_client_sha(redis, sha)
            return await evalsha(sha, len(self.keys), *self.keys, *self.args)


_REDIS_CLUSTER_SLOTS = 16384


def redis_cluster_slot(key: str) -> int:
    """Compute the Redis Cluster CRC16 hash slot (0..16383) for ``key``."""
    raw = key.encode("utf-8")
    start = raw.find(b"{")
    if start != -1:
        end = raw.find(b"}", start + 1)
        if end != -1 and end != start + 1:
            raw = raw[start + 1 : end]
    return binascii.crc_hqx(raw, 0) % _REDIS_CLUSTER_SLOTS


def _is_cluster_mode(backend: RedisKeyspace) -> bool:
    return bool(getattr(backend, "_cluster_mode", False))


def _ensure_same_cluster_slot(keys: Sequence[str], *, context: str) -> None:
    slots = {redis_cluster_slot(key) for key in keys}
    if len(slots) > 1:
        raise UnsupportedCapabilityError(
            f"Cluster 模式下 {context} 涉及多个不同 hash slot，无法单脚本原子执行"
        )


class RedisKeyspace(Protocol):
    """Stable internal key-building contract shared by Redis script callers."""

    def _message_key(self, queue: str, message_id: str) -> str: ...
    def _queue_key(self, queue: str, kind: str) -> str: ...
    def _message_index_key(self) -> str: ...
    def _group_name(self) -> str: ...


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_CREATED_US_OFFSET = 10**18


def _invert_digits(digits: str) -> str:
    return "".join(chr(105 - ord(ch)) for ch in digits)


def priority_sort_key(priority: int, created_at: datetime) -> str:
    """Encode ``(priority DESC, created_at ASC)`` into a fixed ASCII-sortable key."""

    if priority > 0:
        digits = str(priority)
        if len(digits) > 9999:
            raise ValueError("priority magnitude exceeds Redis sort-key precision")
        prio_part = f"a{9999 - len(digits):04d}{_invert_digits(digits)}"
    elif priority == 0:
        prio_part = "b"
    else:
        digits = str(-priority)
        if len(digits) > 9999:
            raise ValueError("priority magnitude exceeds Redis sort-key precision")
        prio_part = f"c{len(digits):04d}{digits}"
    utc_dt = (
        created_at.replace(tzinfo=timezone.utc)
        if created_at.tzinfo is None
        else created_at.astimezone(timezone.utc)
    )
    delta = utc_dt - _EPOCH
    created_us = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    return f"{prio_part}:{created_us + _CREATED_US_OFFSET:020d}"


def priority_message_id(member: str) -> str:
    """Extract ``message_id`` from ``{prio}:{created}:{seq}:{message_id}`` ZSet member."""

    parts = member.split(":", 3)
    return parts[3] if len(parts) == 4 else member


def _resolved_priority_sort_key(
    priority: int, prio_sort_key: str | None, now: float
) -> str:
    if prio_sort_key is not None:
        return prio_sort_key
    return priority_sort_key(priority, datetime.fromtimestamp(now, tz=timezone.utc))


def submit_call(
    backend: RedisKeyspace,
    submission: PreparedSubmission,
    dedup_key: str,
    *,
    max_queue_size: int | None = None,
) -> RedisScriptCall:
    """Build the single-message submit call (ten keys, nineteen args)."""
    expires_at = (
        submission.expires_at_ms / 1000 if submission.expires_at_ms is not None else 0
    )
    now = str(_timestamp(submission.created_at))
    cluster_mode = _is_cluster_mode(backend)
    message_key = backend._message_key(submission.queue, submission.message_id)
    dedup_slot_key = (
        dedup_key or backend._queue_key(submission.queue, "noop")
        if cluster_mode
        else dedup_key
    )
    keys = (
        dedup_slot_key,
        message_key,
        backend._queue_key(submission.queue, "stream"),
        backend._queue_key(submission.queue, "expiry"),
        backend._queue_key(submission.queue, "eq"),
        backend._queue_key(submission.queue, "stats"),
        backend._queue_key(submission.queue, "ready"),
        backend._queue_key(submission.queue, "delayed"),
        backend._queue_key(submission.queue, "priority"),
        backend._queue_key(submission.queue, "meta"),
    )
    if cluster_mode:
        _ensure_same_cluster_slot(keys, context="SUBMIT")
    effective_max_queue_size = (
        submission.max_queue_size if max_queue_size is None else max_queue_size
    )
    return RedisScriptCall(
        SUBMIT,
        keys,
        (
            dedup_key,
            submission.message_id,
            str(submission.dedup_ttl_ms or 0),
            base64.b64encode(submission.envelope).decode("ascii"),
            submission.queue,
            submission.status,
            str(submission.max_attempts),
            now,
            str(expires_at),
            submission.serializer_name,
            submission.serializer_version,
            now,
            str(
                submission.available_at_ms / 1000
                if submission.available_at_ms is not None
                else 0
            ),
            submission.workflow_id or "",
            submission.parent_id or "",
            str(effective_max_queue_size or 0),
            str(submission.priority),
            priority_sort_key(submission.priority, submission.created_at),
            submission.rate_limit_key or "",
        ),
    )


def batch_submit_call(
    backend: RedisKeyspace,
    submissions: list[PreparedSubmission],
    dedup_keys: list[str],
    *,
    max_queue_sizes: Sequence[int | None] | None = None,
) -> RedisScriptCall:
    """Build one atomic batch-submit call (ten keys / nineteen args each)."""
    if _is_cluster_mode(backend) and len({s.queue for s in submissions}) > 1:
        raise UnsupportedCapabilityError(
            "Cluster 模式下 BATCH_SUBMIT 不支持跨队列原子提交"
        )
    keys: list[str] = []
    args: list[str] = [str(len(submissions))]
    resolved_limits = (
        max_queue_sizes
        if max_queue_sizes is not None
        else [submission.max_queue_size for submission in submissions]
    )
    for submission, dedup_key, limit in zip(
        submissions, dedup_keys, resolved_limits, strict=True
    ):
        call = submit_call(
            backend, submission, dedup_key, max_queue_size=limit
        )
        keys.extend(call.keys)
        args.extend(call.args)
    return RedisScriptCall(BATCH_SUBMIT, tuple(keys), tuple(args))


def claim_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    now: float,
    consumer_id: str,
    delivery_id: str,
    token: str,
    lease_until: float,
    entry_id: str,
    expired_cleanup_ttl: float = -1.0,
    trigger_message_id: str | None = None,
    max_concurrency: int | None = None,
    rate_per_second: float | None = None,
    burst: int | None = None,
    max_concurrency_defer_seconds: float = 0.02,
) -> RedisScriptCall:
    resolved_trigger = message_id if trigger_message_id is None else trigger_message_id
    keys = (
        backend._message_key(queue, message_id),
        backend._queue_key(queue, "leases"),
        backend._queue_key(queue, "eq"),
        backend._queue_key(queue, "expiry"),
        backend._queue_key(queue, "stream"),
        backend._queue_key(queue, "ready"),
        backend._queue_key(queue, "cleanup:expired"),
        backend._queue_key(queue, "meta"),
        backend._message_key(queue, resolved_trigger),
        backend._queue_key(queue, "priority"),
        backend._queue_key(queue, "delayed"),
        backend._queue_key(queue, "ratelimit"),
    )
    if _is_cluster_mode(backend):
        _ensure_same_cluster_slot(keys, context="CLAIM")
    return RedisScriptCall(
        CLAIM,
        keys,
        (
            str(now),
            message_id,
            consumer_id,
            delivery_id,
            token,
            str(lease_until),
            backend._group_name(),
            entry_id,
            str(expired_cleanup_ttl),
            resolved_trigger,
            str(max_concurrency or 0),
            f"{rate_per_second:.17g}" if rate_per_second is not None else "0",
            str(burst or 0),
            f"{max_concurrency_defer_seconds:.17g}",
        ),
    )


def finish_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    action: str,
    delivery_id: str,
    token: str,
    now: float,
    reason: str,
    error_type: str,
    retry_available_at: float | None,
    max_attempts: int | None,
    ack_tombstone_ttl: float,
    acked_cleanup_ttl: float = -1.0,
    expired_cleanup_ttl: float = -1.0,
    dead_lettered_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    queue_keys = tuple(
        backend._queue_key(queue, kind)
        if kind != "message"
        else backend._message_key(queue, message_id)
        for kind in (
            "message",
            "leases",
            "expiry",
            "stream",
            "eq",
            "stats",
            "dlq",
            "ready",
            "delayed",
            "retention",
            "cleanup:acked",
            "cleanup:expired",
            "cleanup:dead_lettered",
            "priority",
        )
    )
    keys = (
        queue_keys
        if _is_cluster_mode(backend)
        else (*queue_keys, backend._message_index_key())
    )
    return RedisScriptCall(
        FINISH,
        keys,
        (
            action,
            delivery_id,
            token,
            str(now),
            message_id,
            reason,
            error_type,
            backend._group_name(),
            str(retry_available_at) if retry_available_at is not None else "0",
            str(max_attempts or 0),
            str(ack_tombstone_ttl),
            str(acked_cleanup_ttl),
            str(expired_cleanup_ttl),
            str(dead_lettered_cleanup_ttl),
        ),
    )


def extend_lease_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    delivery_id: str,
    token: str,
    lease_until: float,
    expired_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    return RedisScriptCall(
        EXTEND_LEASE,
        (
            backend._message_key(queue, message_id),
            backend._queue_key(queue, "leases"),
            backend._queue_key(queue, "stream"),
            backend._queue_key(queue, "expiry"),
            backend._queue_key(queue, "eq"),
            backend._queue_key(queue, "cleanup:expired"),
        ),
        (
            delivery_id,
            token,
            str(lease_until),
            message_id,
            backend._group_name(),
            str(expired_cleanup_ttl),
        ),
    )


def pel_recover_call(
    backend: RedisKeyspace, *, queue: str, message_id: str, entry_id: str
) -> RedisScriptCall:
    return RedisScriptCall(
        PEL_RECOVER,
        (
            backend._message_key(queue, message_id),
            backend._queue_key(queue, "stream"),
            backend._queue_key(queue, "stats"),
        ),
        (backend._group_name(), entry_id, message_id),
    )


def pel_recover_batch_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    entries: Sequence[tuple[str, str]],
) -> RedisScriptCall:
    """Build one batched PEL recovery call for ``(entry_id, message_id)`` pairs."""
    return RedisScriptCall(
        PEL_RECOVER_BATCH,
        (
            backend._queue_key(queue, "stream"),
            backend._queue_key(queue, "stats"),
            *(backend._message_key(queue, message_id) for _, message_id in entries),
        ),
        (
            backend._group_name(),
            *(value for pair in entries for value in pair),
        ),
    )


def due_delayed_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    now: float,
    expired_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    return RedisScriptCall(
        DUE_DELAYED,
        tuple(
            backend._queue_key(queue, kind)
            if kind != "message"
            else backend._message_key(queue, message_id)
            for kind in (
                "message",
                "delayed",
                "ready",
                "stream",
                "eq",
                "expiry",
                "cleanup:expired",
                "priority",
            )
        ),
        (str(now), message_id, str(expired_cleanup_ttl)),
    )


def due_delayed_batch_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_ids: Sequence[str],
    now: float,
    expired_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    """Build one batched delayed-promotion call for up to ``batch_size`` messages."""
    return RedisScriptCall(
        DUE_DELAYED_BATCH,
        (
            *(
                backend._queue_key(queue, kind)
                for kind in (
                    "delayed",
                    "ready",
                    "stream",
                    "eq",
                    "expiry",
                    "cleanup:expired",
                    "priority",
                )
            ),
            *(backend._message_key(queue, message_id) for message_id in message_ids),
        ),
        (str(now), str(expired_cleanup_ttl), *message_ids),
    )


def expire_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    now: float,
    expired_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    return RedisScriptCall(
        EXPIRE,
        tuple(
            backend._queue_key(queue, kind)
            if kind != "message"
            else backend._message_key(queue, message_id)
            for kind in (
                "message",
                "leases",
                "expiry",
                "stream",
                "eq",
                "ready",
                "delayed",
                "cleanup:expired",
                "priority",
            )
        ),
        (str(now), backend._group_name(), message_id, str(expired_cleanup_ttl)),
    )


def expire_batch_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_ids: Sequence[str],
    now: float,
    expired_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    """Build one batched expiry call for up to ``batch_size`` messages."""
    return RedisScriptCall(
        EXPIRE_BATCH,
        (
            *(
                backend._queue_key(queue, kind)
                for kind in (
                    "leases",
                    "expiry",
                    "stream",
                    "eq",
                    "ready",
                    "delayed",
                    "cleanup:expired",
                    "priority",
                )
            ),
            *(backend._message_key(queue, message_id) for message_id in message_ids),
        ),
        (str(now), backend._group_name(), str(expired_cleanup_ttl), *message_ids),
    )


def reclaim_lease_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    now: float,
    expired_cleanup_ttl: float = -1.0,
    dead_lettered_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    return RedisScriptCall(
        RECLAIM_LEASE,
        tuple(
            backend._queue_key(queue, kind)
            if kind != "message"
            else backend._message_key(queue, message_id)
            for kind in (
                "message",
                "leases",
                "expiry",
                "stream",
                "dlq",
                "stats",
                "eq",
                "ready",
                "cleanup:expired",
                "cleanup:dead_lettered",
                "priority",
            )
        ),
        (
            str(now),
            backend._group_name(),
            message_id,
            str(expired_cleanup_ttl),
            str(dead_lettered_cleanup_ttl),
        ),
    )


def reclaim_lease_batch_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_ids: Sequence[str],
    now: float,
    expired_cleanup_ttl: float = -1.0,
    dead_lettered_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    """Build one batched lease-reclaim call for up to ``batch_size`` messages."""
    return RedisScriptCall(
        RECLAIM_LEASE_BATCH,
        (
            *(
                backend._queue_key(queue, kind)
                for kind in (
                    "leases",
                    "expiry",
                    "stream",
                    "dlq",
                    "stats",
                    "eq",
                    "ready",
                    "cleanup:expired",
                    "cleanup:dead_lettered",
                    "priority",
                )
            ),
            *(backend._message_key(queue, message_id) for message_id in message_ids),
        ),
        (
            str(now),
            backend._group_name(),
            str(expired_cleanup_ttl),
            str(dead_lettered_cleanup_ttl),
            *message_ids,
        ),
    )


def cleanup_acked_call(
    backend: RedisKeyspace, *, queue: str, message_id: str, now: float
) -> RedisScriptCall:
    """Build conditional ACK payload pruning for a due tombstone."""

    return RedisScriptCall(
        CLEANUP_ACKED,
        (
            backend._message_key(queue, message_id),
            backend._queue_key(queue, "retention"),
        ),
        (str(now), message_id),
    )


def cleanup_acked_batch_call(
    backend: RedisKeyspace, *, queue: str, message_ids: Sequence[str], now: float
) -> RedisScriptCall:
    """Build batched conditional ACK payload pruning for due tombstones."""
    return RedisScriptCall(
        CLEANUP_ACKED_BATCH,
        (
            backend._queue_key(queue, "retention"),
            *(backend._message_key(queue, message_id) for message_id in message_ids),
        ),
        (str(now), *message_ids),
    )


def cleanup_terminal_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    status: MessageStatus,
    message_ids: Sequence[str],
    now: float,
) -> RedisScriptCall:
    """Build batched permanent cleanup for due terminal messages of one status."""

    audit_kind = {
        MessageStatus.DEAD_LETTERED: "dlq",
        MessageStatus.EXPIRED: "eq",
    }.get(status)
    cleanup_zset = backend._queue_key(queue, f"cleanup:{status.value}")
    cluster_mode = _is_cluster_mode(backend)
    audit_key = (
        backend._queue_key(queue, audit_kind)
        if audit_kind is not None
        else (cleanup_zset if cluster_mode else "")
    )
    index_key = cleanup_zset if cluster_mode else backend._message_index_key()
    return RedisScriptCall(
        CLEANUP_TERMINAL,
        (
            cleanup_zset,
            backend._queue_key(queue, "retention"),
            audit_key,
            index_key,
            *(backend._message_key(queue, message_id) for message_id in message_ids),
        ),
        (str(now), status.value, *message_ids),
    )


def _replay_keys(
    backend: RedisKeyspace,
    *,
    source_queue: str,
    target_queue: str,
    audit_kind: str,
    cleanup_kind: str,
    message_id: str,
    old_dedup_key: str,
    new_dedup_key: str,
) -> tuple[str, ...]:
    cluster_mode = _is_cluster_mode(backend)
    if cluster_mode and source_queue != target_queue:
        raise UnsupportedCapabilityError(
            "Cluster 模式下 replay 不支持跨队列目标 target_queue"
        )
    source_msg_key = backend._message_key(source_queue, message_id)
    keys = (
        source_msg_key,
        backend._queue_key(source_queue, audit_kind),
        backend._queue_key(target_queue, "stream"),
        backend._queue_key(target_queue, "expiry"),
        backend._queue_key(target_queue, "ready"),
        old_dedup_key or source_msg_key if cluster_mode else old_dedup_key,
        new_dedup_key or source_msg_key if cluster_mode else new_dedup_key,
        backend._message_key(target_queue, message_id),
        source_msg_key if cluster_mode else backend._message_index_key(),
        backend._queue_key(source_queue, cleanup_kind),
        backend._queue_key(target_queue, "priority"),
        backend._queue_key(target_queue, "meta"),
    )
    if cluster_mode:
        _ensure_same_cluster_slot(keys, context="REPLAY")
    return keys


def replay_dead_letter_call(
    backend: RedisKeyspace,
    *,
    source_queue: str,
    target_queue: str,
    message_id: str,
    envelope: str,
    attempt: str,
    expires_at: float,
    now: float,
    old_dedup_key: str,
    new_dedup_key: str,
    keep: bool,
    replacement_ttl: int,
    priority: int = 0,
    prio_sort_key: str | None = None,
) -> RedisScriptCall:
    return RedisScriptCall(
        REPLAY_DEAD_LETTER,
        _replay_keys(
            backend,
            source_queue=source_queue,
            target_queue=target_queue,
            audit_kind="dlq",
            cleanup_kind="cleanup:dead_lettered",
            message_id=message_id,
            old_dedup_key=old_dedup_key,
            new_dedup_key=new_dedup_key,
        ),
        (
            message_id,
            envelope,
            target_queue,
            attempt,
            str(expires_at),
            str(now),
            "1" if keep else "0",
            str(replacement_ttl),
            str(priority),
            _resolved_priority_sort_key(priority, prio_sort_key, now),
        ),
    )


def replay_expired_call(
    backend: RedisKeyspace,
    *,
    source_queue: str,
    target_queue: str,
    message_id: str,
    envelope: str,
    expires_at: float,
    now: float,
    old_dedup_key: str,
    new_dedup_key: str,
    keep: bool,
    replacement_ttl: int,
    priority: int = 0,
    prio_sort_key: str | None = None,
) -> RedisScriptCall:
    return RedisScriptCall(
        REPLAY_EXPIRED,
        _replay_keys(
            backend,
            source_queue=source_queue,
            target_queue=target_queue,
            audit_kind="eq",
            cleanup_kind="cleanup:expired",
            message_id=message_id,
            old_dedup_key=old_dedup_key,
            new_dedup_key=new_dedup_key,
        ),
        (
            message_id,
            envelope,
            str(expires_at),
            str(now),
            "1" if keep else "0",
            str(replacement_ttl),
            target_queue,
            str(priority),
            _resolved_priority_sort_key(priority, prio_sort_key, now),
        ),
    )


def cancel_message_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    message_id: str,
    now: float,
    reason: str = "",
    cancelled_cleanup_ttl: float = -1.0,
) -> RedisScriptCall:
    """Build atomic cancel transition for one READY or DELAYED message."""

    return RedisScriptCall(
        CANCEL_MESSAGE,
        (
            backend._message_key(queue, message_id),
            backend._queue_key(queue, "stream"),
            backend._queue_key(queue, "ready"),
            backend._queue_key(queue, "delayed"),
            backend._queue_key(queue, "expiry"),
            backend._queue_key(queue, "cleanup:cancelled"),
            backend._queue_key(queue, "priority"),
        ),
        (
            message_id,
            backend._group_name(),
            str(now),
            reason,
            str(cancelled_cleanup_ttl),
        ),
    )


def delete_audit_batch_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    status: MessageStatus,
    message_ids: Sequence[str],
) -> RedisScriptCall:
    """Build atomic batch deletion for DLQ/EQ entries and their message hashes."""

    audit_kind = {
        MessageStatus.DEAD_LETTERED: "dlq",
        MessageStatus.EXPIRED: "eq",
    }[status]
    audit_key = backend._queue_key(queue, audit_kind)
    cleanup_zset = backend._queue_key(queue, f"cleanup:{status.value}")
    retention_zset = backend._queue_key(queue, "retention")
    cluster_mode = _is_cluster_mode(backend)
    index_key = audit_key if cluster_mode else backend._message_index_key()
    keys = (
        audit_key,
        cleanup_zset,
        retention_zset,
        index_key,
        *(backend._message_key(queue, message_id) for message_id in message_ids),
    )
    if cluster_mode:
        _ensure_same_cluster_slot(keys, context="DELETE_AUDIT_BATCH")
    return RedisScriptCall(
        DELETE_AUDIT_BATCH,
        keys,
        (status.value, *message_ids),
    )


def set_queue_paused_call(
    backend: RedisKeyspace,
    *,
    queue: str,
    paused: bool,
    updated_at: float,
) -> RedisScriptCall:
    """Build atomic queue pause/resume update on the queue-scoped meta hash."""

    return RedisScriptCall(
        SET_QUEUE_PAUSED,
        (backend._queue_key(queue, "meta"),),
        ("1" if paused else "0", str(updated_at)),
    )
