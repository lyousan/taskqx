"""提交准入扩展点使用的已准备提交对象。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from ..capabilities import DedupGuarantee, SubmissionCapabilities
from ..config import QueueConfig
from ..errors import ValidationError
from ..payloads import normalize_payload
from ..serialization import Serializer
from ..types import (
    SubmitRequest,
    SubmitResult,
    validate_priority,
    validate_rate_limit_key,
)


@dataclass(frozen=True, slots=True)
class ValidatedSubmissionParameters:
    """Normalized submission parameters verified before submit interceptors run."""

    config: QueueConfig
    dedup_ttl: timedelta | None
    max_attempts: int
    encoded_payload: Any
    schema_name: str | None
    schema_version: str | None
    priority: int
    rate_limit_key: str | None


def validate_submission_request(
    request: SubmitRequest,
    *,
    validate_queue: Callable[[str], None],
    queue_config: Callable[[str], QueueConfig],
    has_queue_config: bool,
    default_dedup_ttl: timedelta | None,
    serializer: Serializer,
    ensure_store: Callable[[str], Any] | None = None,
) -> ValidatedSubmissionParameters:
    """Validate submission parameters and payload serialization before interceptors."""

    if not isinstance(request, SubmitRequest):
        raise ValidationError("submit 只接受 SubmitRequest 或关键字参数")
    validate_queue(request.queue)
    priority_value = validate_priority(request.priority)
    rate_limit_key_value = validate_rate_limit_key(request.rate_limit_key)
    if ensure_store is not None:
        store = ensure_store(request.queue)
        store_caps = getattr(store, "capabilities", None)
        if (
            store_caps is not None
            and getattr(store_caps, "dedup_guarantee", None) is DedupGuarantee.NONE
            and request.dedup_key is not None
        ):
            raise ValidationError("当前 SubmissionStore 不支持 dedup")
    if (request.dedup_key is None) != (request.dedup_scope is None):
        raise ValidationError("dedup_key 与 dedup_scope 必须同时提供")
    config = queue_config(request.queue)
    ttl = (
        (config.default_dedup_ttl if has_queue_config else default_dedup_ttl)
        if request.dedup_ttl is None
        else request.dedup_ttl
    )
    if ttl is not None and not isinstance(ttl, timedelta):
        raise ValidationError("dedup_ttl 必须是 timedelta")
    if request.dedup_key is not None and (ttl is None or ttl.total_seconds() <= 0):
        raise ValidationError("启用去重时必须提供正数 dedup_ttl 或配置默认值")
    attempts = (
        request.max_attempts if request.max_attempts is not None else config.max_attempts
    )
    if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
        raise ValidationError("max_attempts 必须大于等于 1")
    if request.delay is not None and not isinstance(request.delay, timedelta):
        raise ValidationError("delay 必须是 timedelta")
    if request.delay is not None and request.delay.total_seconds() < 0:
        raise ValidationError("delay 不能为负数")
    if request.expires_at is not None and (
        not isinstance(request.expires_at, datetime) or request.expires_at.tzinfo is None
    ):
        raise ValidationError("expires_at 必须带时区")
    if request.metadata is not None and not isinstance(request.metadata, Mapping):
        raise ValidationError("metadata 必须是 Mapping 或 None")
    if request.metadata is not None:
        serializer.dumps(dict(request.metadata))
    encoded_payload, schema = normalize_payload(
        request.payload, payload_type=request.payload_type
    )
    payload_bytes = serializer.dumps(encoded_payload)
    if (
        config.max_payload_bytes is not None
        and len(payload_bytes) > config.max_payload_bytes
    ):
        raise ValidationError(
            f"payload 超过 queue {request.queue!r} 的 max_payload_bytes 限制"
        )
    return ValidatedSubmissionParameters(
        config=config,
        dedup_ttl=ttl,
        max_attempts=attempts,
        encoded_payload=encoded_payload,
        schema_name=schema.name if schema else request.payload_schema_name,
        schema_version=schema.version if schema else request.payload_schema_version,
        priority=priority_value,
        rate_limit_key=rate_limit_key_value,
    )


@dataclass(frozen=True, slots=True)
class PreparedSubmission:
    """Broker 已完成校验和序列化、可由任意 Store 原子提交的载荷。"""

    message_id: str
    queue: str
    envelope: bytes
    status: str
    created_at: datetime
    expires_at_ms: int | None
    dedup_scope: str | None
    dedup_key: str | None
    dedup_ttl_ms: int | None
    max_attempts: int
    serializer_name: str
    serializer_version: str
    available_at_ms: int | None = None
    workflow_id: str | None = None
    parent_id: str | None = None
    max_queue_size: int | None = None
    priority: int = 0
    rate_limit_key: str | None = None

    def __post_init__(self) -> None:
        validate_priority(self.priority)
        validate_rate_limit_key(self.rate_limit_key)


def resolve_max_queue_size(
    broker: object, submission: PreparedSubmission
) -> int | None:
    """Resolve effective ``max_queue_size`` from prepared draft or broker config."""

    if submission.max_queue_size is not None:
        return submission.max_queue_size
    queue_config_fn = getattr(broker, "_queue_config", None)
    if callable(queue_config_fn):
        limit = getattr(queue_config_fn(submission.queue), "max_queue_size", None)
        if isinstance(limit, int) and not isinstance(limit, bool):
            return limit
    return None


class CallbackSubmissionStore:
    """兼容旧式 callable 的轻量适配器。

    内置 broker 使用专用 Store；此类仅保留给需要将外部提交函数接入协议的用户。
    """

    capabilities = SubmissionCapabilities(
        dedup_guarantee=DedupGuarantee.EXACT,
        per_key_dedup_ttl=True,
        stores_original_message_id=True,
        atomic_submit=True,
        batch_submit=False,
        cross_queue_batch_atomic=False,
    )

    def __init__(
        self, submitter: Callable[[PreparedSubmission], Awaitable[SubmitResult]]
    ) -> None:
        self._submitter = submitter

    async def submit(self, submission: PreparedSubmission) -> SubmitResult:
        """将完整的已准备对象交给回调。"""
        return await self._submitter(submission)

    async def submit_many(
        self, submissions: list[PreparedSubmission]
    ) -> list[SubmitResult]:
        """逐项委托；能力声明明确该适配器不提供批量原子性。"""

        return [await self.submit(item) for item in submissions]
