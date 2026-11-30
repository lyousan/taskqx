"""Typed Redis Lua invocation layouts.

Keeping these builders beside the scripts makes the Python/Lua boundary explicit:
every ``KEYS[n]`` and ``ARGV[n]`` position is constructed in one place and can
be asserted without a Redis server.
"""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol
from weakref import WeakKeyDictionary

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


class RedisKeyspace(Protocol):
    """Stable internal key-building contract shared by Redis script callers."""

    def _message_key(self, queue: str, message_id: str) -> str: ...
    def _queue_key(self, queue: str, kind: str) -> str: ...
    def _message_index_key(self) -> str: ...
    def _group_name(self) -> str: ...


def submit_call(
    backend: RedisKeyspace, submission: PreparedSubmission, dedup_key: str
) -> RedisScriptCall:
    """Build the single-message submit call (eight keys, fifteen args)."""
    expires_at = (
        submission.expires_at_ms / 1000 if submission.expires_at_ms is not None else 0
    )
    now = str(_timestamp(submission.created_at))
    return RedisScriptCall(
        SUBMIT,
        (
            dedup_key,
            backend._message_key(submission.queue, submission.message_id),
            backend._queue_key(submission.queue, "stream"),
            backend._queue_key(submission.queue, "expiry"),
            backend._queue_key(submission.queue, "eq"),
            backend._queue_key(submission.queue, "stats"),
            backend._queue_key(submission.queue, "ready"),
            backend._queue_key(submission.queue, "delayed"),
        ),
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
        ),
    )


def batch_submit_call(
    backend: RedisKeyspace, submissions: list[PreparedSubmission], dedup_keys: list[str]
) -> RedisScriptCall:
    """Build one atomic batch-submit call (eight keys / fifteen args each)."""
    keys: list[str] = []
    args: list[str] = [str(len(submissions))]
    for submission, dedup_key in zip(submissions, dedup_keys, strict=True):
        call = submit_call(backend, submission, dedup_key)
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
) -> RedisScriptCall:
    return RedisScriptCall(
        CLAIM,
        (
            backend._message_key(queue, message_id),
            backend._queue_key(queue, "leases"),
            backend._queue_key(queue, "eq"),
            backend._queue_key(queue, "expiry"),
            backend._queue_key(queue, "stream"),
            backend._queue_key(queue, "ready"),
            backend._queue_key(queue, "cleanup:expired"),
        ),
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
    return RedisScriptCall(
        FINISH,
        (
            *(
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
                )
            ),
            backend._message_index_key(),
        ),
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
    return RedisScriptCall(
        CLEANUP_TERMINAL,
        (
            backend._queue_key(queue, f"cleanup:{status.value}"),
            backend._queue_key(queue, "retention"),
            backend._queue_key(queue, audit_kind) if audit_kind is not None else "",
            backend._message_index_key(),
            *(backend._message_key(queue, message_id) for message_id in message_ids),
        ),
        (str(now), status.value, *message_ids),
    )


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
) -> RedisScriptCall:
    return RedisScriptCall(
        REPLAY_DEAD_LETTER,
        (
            backend._message_key(source_queue, message_id),
            backend._queue_key(source_queue, "dlq"),
            backend._queue_key(target_queue, "stream"),
            backend._queue_key(target_queue, "expiry"),
            backend._queue_key(target_queue, "ready"),
            old_dedup_key,
            new_dedup_key,
            backend._message_key(target_queue, message_id),
            backend._message_index_key(),
            backend._queue_key(source_queue, "cleanup:dead_lettered"),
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
) -> RedisScriptCall:
    return RedisScriptCall(
        REPLAY_EXPIRED,
        (
            backend._message_key(source_queue, message_id),
            backend._queue_key(source_queue, "eq"),
            backend._queue_key(target_queue, "stream"),
            backend._queue_key(target_queue, "expiry"),
            backend._queue_key(target_queue, "ready"),
            old_dedup_key,
            new_dedup_key,
            backend._message_key(target_queue, message_id),
            backend._message_index_key(),
            backend._queue_key(source_queue, "cleanup:expired"),
        ),
        (
            message_id,
            envelope,
            str(expires_at),
            str(now),
            "1" if keep else "0",
            str(replacement_ttl),
            target_queue,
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
        ),
        (
            message_id,
            backend._group_name(),
            str(now),
            reason,
            str(cancelled_cleanup_ttl),
        ),
    )
