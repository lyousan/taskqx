"""Redis SubmissionStore implementations and their atomic Lua admission boundary."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import timedelta
from typing import Any, Protocol, TypeGuard

from ..broker.redis_calls import RedisKeyspace, batch_submit_call, submit_call
from ..capabilities import DedupGuarantee, SubmissionCapabilities
from ..errors import (
    BrokerClosedError,
    QueueFullError,
    UnsupportedCapabilityError,
    ValidationError,
)
from ..types import SubmitDecision, SubmitResult
from .base import PreparedSubmission, resolve_max_queue_size


class RedisSubmissionBackend(RedisKeyspace, Protocol):
    """Internal Store dependency contract, including its Redis client adapter."""

    _redis: Any

    def _ensure_open(self) -> None: ...
    def _dedup_key(
        self, scope: str, key: str, *, queue: str | None = None
    ) -> str: ...


class _RedisStoreBackend:
    """Minimal backend adapter for configuring a store from a Redis client."""

    def __init__(
        self, redis: Any, namespace: str, *, cluster_mode: bool = False
    ) -> None:
        self._redis, self._namespace, self._closed = redis, namespace, False
        self._cluster_mode = cluster_mode

    def _ensure_open(self) -> None:
        if self._closed:
            raise BrokerClosedError("broker 已关闭")

    def _queue_tag(self, queue: str) -> str:
        return f"{{{self._namespace}:queue:{queue}}}"

    def _queue_key(self, queue: str, kind: str) -> str:
        if self._cluster_mode:
            return f"{self._queue_tag(queue)}:{kind}"
        return f"{self._namespace}:queue:{queue}:{kind}"

    def _message_key(self, queue: str, message_id: str) -> str:
        if self._cluster_mode:
            return f"{self._queue_tag(queue)}:message:{message_id}"
        return f"{self._namespace}:queue:{queue}:message:{message_id}"

    def _dedup_key(
        self, scope: str, key: str, *, queue: str | None = None
    ) -> str:
        scope_hash = hashlib.sha256(scope.encode()).hexdigest()
        key_hash = hashlib.sha256(key.encode()).hexdigest()
        if self._cluster_mode:
            if queue is None:
                raise UnsupportedCapabilityError(
                    "Cluster 模式下 dedup key 必须绑定到具体 queue"
                )
            return f"{self._queue_tag(queue)}:dedup:{scope_hash}:{key_hash}"
        return f"{self._namespace}:dedup:{scope_hash}:{key_hash}"

    def _group_name(self) -> str:
        return "taskqx"

    def _message_index_key(self) -> str:
        return f"{self._namespace}:message-index"


def _is_submission_backend(value: object) -> TypeGuard[RedisSubmissionBackend]:
    return all(
        hasattr(value, name)
        for name in (
            "_redis",
            "_ensure_open",
            "_dedup_key",
            "_message_key",
            "_queue_key",
            "_group_name",
            "_message_index_key",
        )
    )


class RedisSubmissionStore:
    """Redis Lua submission store; the default variant refuses dedup requests."""

    capabilities = SubmissionCapabilities(
        dedup_guarantee=DedupGuarantee.NONE,
        per_key_dedup_ttl=False,
        stores_original_message_id=False,
        atomic_submit=True,
        batch_submit=True,
        batch_atomic=True,
        cross_queue_batch_atomic=True,
        global_dedup=False,
    )

    def __init__(
        self,
        broker: object,
        *,
        namespace: str = "taskqx",
        cluster_mode: bool | None = None,
    ) -> None:
        if cluster_mode is not None and not isinstance(cluster_mode, bool):
            raise ValidationError("cluster_mode 必须为 bool 或 None")
        if _is_submission_backend(broker):
            backend_cluster = bool(getattr(broker, "_cluster_mode", False))
            if cluster_mode is not None and cluster_mode != backend_cluster:
                raise UnsupportedCapabilityError(
                    "SubmissionStore 的 cluster_mode 与 RedisBroker 不一致"
                )
            self._cluster_mode = backend_cluster
            self._broker: RedisSubmissionBackend = broker
        else:
            self._cluster_mode = bool(cluster_mode)
            self._broker = _RedisStoreBackend(
                broker, namespace, cluster_mode=self._cluster_mode
            )
        self.capabilities = replace(
            type(self).capabilities,
            cross_queue_batch_atomic=not self._cluster_mode,
            global_dedup=(
                type(self).capabilities.global_dedup and not self._cluster_mode
            ),
        )

    def _dedup_redis_key(self, submission: PreparedSubmission) -> str:
        if submission.dedup_key is not None:
            raise ValidationError("当前 SubmissionStore 不支持 dedup")
        return ""

    @staticmethod
    def _raise_if_queue_full(values: Any) -> None:
        if values and int(values[0]) == -1:
            raise QueueFullError(
                f"queue {str(values[1])!r} 活跃积压已达到 max_queue_size={int(values[2])}"
            )

    async def submit(self, submission: PreparedSubmission) -> SubmitResult:
        self._broker._ensure_open()
        values = await submit_call(
            self._broker,
            submission,
            self._dedup_redis_key(submission),
            max_queue_size=resolve_max_queue_size(self._broker, submission),
        ).execute(self._broker._redis)
        self._raise_if_queue_full(values)
        if int(values[0]) == 0:
            ttl_left = int(values[2])
            return SubmitResult(
                str(values[1]),
                False,
                SubmitDecision.DUPLICATE,
                str(values[1]),
                dedup_expires_at=submission.created_at
                + timedelta(milliseconds=max(ttl_left, 0)),
            )
        return SubmitResult(
            submission.message_id,
            True,
            SubmitDecision.ACCEPTED,
            stream_entry_id=str(values[3]),
            dedup_expires_at=(
                submission.created_at + timedelta(milliseconds=submission.dedup_ttl_ms)
                if submission.dedup_ttl_ms is not None
                else None
            ),
        )

    async def submit_many(
        self, submissions: list[PreparedSubmission]
    ) -> list[SubmitResult]:
        if not submissions:
            return []
        self._broker._ensure_open()
        if self._cluster_mode and len({submission.queue for submission in submissions}) > 1:
            raise UnsupportedCapabilityError(
                "Cluster 模式下 submit_many(..., atomic=True) 不支持跨队列原子提交"
            )
        values = await batch_submit_call(
            self._broker,
            submissions,
            [self._dedup_redis_key(submission) for submission in submissions],
            max_queue_sizes=[
                resolve_max_queue_size(self._broker, submission)
                for submission in submissions
            ],
        ).execute(self._broker._redis)
        self._raise_if_queue_full(values)
        results: list[SubmitResult] = []
        for index, submission in enumerate(submissions):
            accepted, message_id, ttl_or_entry, entry = values[
                index * 4 : index * 4 + 4
            ]
            if int(accepted) == 0:
                results.append(
                    SubmitResult(
                        str(message_id),
                        False,
                        SubmitDecision.DUPLICATE,
                        str(message_id),
                        dedup_expires_at=submission.created_at
                        + timedelta(milliseconds=max(int(ttl_or_entry), 0)),
                    )
                )
            else:
                results.append(
                    SubmitResult(
                        submission.message_id,
                        True,
                        SubmitDecision.ACCEPTED,
                        stream_entry_id=str(entry),
                        dedup_expires_at=(
                            submission.created_at
                            + timedelta(milliseconds=submission.dedup_ttl_ms)
                            if submission.dedup_ttl_ms is not None
                            else None
                        ),
                    )
                )
        return results


class RedisStringDedupSubmissionStore(RedisSubmissionStore):
    """Exact dedup admission implemented as Redis string + PX TTL in the same Lua call."""

    capabilities = SubmissionCapabilities(
        dedup_guarantee=DedupGuarantee.EXACT,
        per_key_dedup_ttl=True,
        stores_original_message_id=True,
        atomic_submit=True,
        batch_submit=True,
        batch_atomic=True,
        cross_queue_batch_atomic=True,
        global_dedup=True,
    )

    def _dedup_redis_key(self, submission: PreparedSubmission) -> str:
        if submission.dedup_key is None:
            return ""
        assert (
            submission.dedup_scope is not None and submission.dedup_ttl_ms is not None
        )
        if self._cluster_mode:
            return self._broker._dedup_key(
                submission.dedup_scope, submission.dedup_key, queue=submission.queue
            )
        return self._broker._dedup_key(submission.dedup_scope, submission.dedup_key)
