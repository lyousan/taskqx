"""统一的 queue 级运行配置。"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING

from .errors import ValidationError
from .retry import RetryPolicy

if TYPE_CHECKING:
    from .types import MessageStatus


def normalize_duration_seconds(
    value: float | timedelta | None,
    label: str,
    *,
    allow_zero: bool = False,
) -> float | None:
    """校验并转换可选时长参数（秒或 timedelta）为有限秒数。"""
    if value is None:
        return None
    qualifier = "非负" if allow_zero else "正"
    if isinstance(value, bool):
        raise ValidationError(f"{label} 必须为{qualifier}数或{qualifier}数 timedelta")
    if isinstance(value, timedelta):
        seconds = value.total_seconds()
    elif isinstance(value, (int, float)):
        seconds = float(value)
    else:
        raise ValidationError(f"{label} 必须为{qualifier}数或{qualifier}数 timedelta")
    if not math.isfinite(seconds) or (seconds < 0 if allow_zero else seconds <= 0):
        raise ValidationError(f"{label} 必须为{qualifier}数或{qualifier}数 timedelta")
    return seconds


def _validate_optional_non_negative_ttl(value: timedelta | None, label: str) -> None:
    if value is not None and (
        not isinstance(value, timedelta) or value.total_seconds() < 0
    ):
        raise ValidationError(f"{label} 必须为非负 timedelta 或 None")


@dataclass(frozen=True, slots=True)
class AutoCleanupConfig:
    """终态消息自动清理策略。

    默认开启：ACKED 消息在 5 分钟 tombstone 剪枝后，默认 1 小时后彻底删除；
    EXPIRED 与 DEAD_LETTERED 默认不自动清理，可显式配置 TTL（``timedelta(0)``
    表示终结时立即清理）。
    """

    enabled: bool = True
    acked_ttl: timedelta | None = timedelta(hours=1)
    expired_ttl: timedelta | None = None
    dead_lettered_ttl: timedelta | None = None
    cancelled_ttl: timedelta | None = None
    batch_size: int = 100
    interval: timedelta = timedelta(seconds=5)

    def __post_init__(self) -> None:
        if not isinstance(self.enabled, bool):
            raise ValidationError("AutoCleanupConfig.enabled 必须为 bool")
        _validate_optional_non_negative_ttl(
            self.acked_ttl, "AutoCleanupConfig.acked_ttl"
        )
        _validate_optional_non_negative_ttl(
            self.expired_ttl, "AutoCleanupConfig.expired_ttl"
        )
        _validate_optional_non_negative_ttl(
            self.dead_lettered_ttl, "AutoCleanupConfig.dead_lettered_ttl"
        )
        _validate_optional_non_negative_ttl(
            self.cancelled_ttl, "AutoCleanupConfig.cancelled_ttl"
        )
        if (
            isinstance(self.batch_size, bool)
            or not isinstance(self.batch_size, int)
            or self.batch_size < 1
        ):
            raise ValidationError("AutoCleanupConfig.batch_size 必须为正整数")
        if (
            not isinstance(self.interval, timedelta)
            or self.interval.total_seconds() <= 0
        ):
            raise ValidationError("AutoCleanupConfig.interval 必须为正数 timedelta")

    def ttl_for(self, status: MessageStatus) -> timedelta | None:
        """返回指定状态对应的清理 TTL；未启用或非终态返回 ``None``。"""
        if not self.enabled:
            return None
        from .types import MessageStatus as _MessageStatus

        if status is _MessageStatus.ACKED:
            return self.acked_ttl
        if status is _MessageStatus.EXPIRED:
            return self.expired_ttl
        if status is _MessageStatus.DEAD_LETTERED:
            return self.dead_lettered_ttl
        if status is _MessageStatus.CANCELLED:
            return self.cancelled_ttl
        return None

    @property
    def statuses(self) -> frozenset[MessageStatus]:
        """返回当前配置开启自动清理的终态集合。"""
        from .types import MessageStatus as _MessageStatus

        return frozenset(
            status
            for status in (
                _MessageStatus.ACKED,
                _MessageStatus.EXPIRED,
                _MessageStatus.DEAD_LETTERED,
                _MessageStatus.CANCELLED,
            )
            if self.ttl_for(status) is not None
        )


@dataclass(frozen=True, slots=True)
class RateLimitConfig:
    """队列级令牌桶速率限制策略。"""

    rate_per_second: float
    burst: int

    def __post_init__(self) -> None:
        if (
            isinstance(self.rate_per_second, bool)
            or not isinstance(self.rate_per_second, (int, float))
            or not math.isfinite(float(self.rate_per_second))
            or float(self.rate_per_second) <= 0
        ):
            raise ValidationError("RateLimitConfig.rate_per_second 必须为正有限数值")
        if (
            isinstance(self.burst, bool)
            or not isinstance(self.burst, int)
            or self.burst < 1
        ):
            raise ValidationError("RateLimitConfig.burst 必须为正整数")
        object.__setattr__(self, "rate_per_second", float(self.rate_per_second))


@dataclass(frozen=True, slots=True)
class QueueConfig:
    """一个队列的默认策略。

    单次 ``submit``/``worker`` 参数优先于此配置，此配置再优先于 broker 默认值。
    """

    max_attempts: int = 3
    lease: timedelta = timedelta(minutes=5)
    # ``None`` preserves the message-level max_attempts limit.  An explicit
    # policy adds worker-side exception classification/backoff and may impose
    # a stricter limit, exactly like the v0.2 worker argument.
    retry_policy: RetryPolicy | None = None
    default_dedup_ttl: timedelta | None = None
    max_payload_bytes: int | None = None
    ack_tombstone_ttl: timedelta | None = None
    auto_cleanup: AutoCleanupConfig | None = None
    handler_timeout: timedelta | float | None = None
    max_queue_size: int | None = None
    inline_maintenance: bool | None = None
    inline_maintenance_interval: timedelta | float | None = None
    rate_limit: RateLimitConfig | None = None
    max_concurrency: int | None = None

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_attempts, bool)
            or not isinstance(self.max_attempts, int)
            or self.max_attempts < 1
        ):
            raise ValidationError("QueueConfig.max_attempts 必须大于等于 1")
        if not isinstance(self.lease, timedelta) or self.lease.total_seconds() <= 0:
            raise ValidationError("QueueConfig.lease 必须为正数 timedelta")
        if self.retry_policy is not None and not isinstance(
            self.retry_policy, RetryPolicy
        ):
            raise ValidationError("QueueConfig.retry_policy 必须是 RetryPolicy 或 None")
        if self.default_dedup_ttl is not None and (
            not isinstance(self.default_dedup_ttl, timedelta)
            or self.default_dedup_ttl.total_seconds() <= 0
        ):
            raise ValidationError("QueueConfig.default_dedup_ttl 必须为正数")
        if self.max_payload_bytes is not None and (
            isinstance(self.max_payload_bytes, bool)
            or not isinstance(self.max_payload_bytes, int)
            or self.max_payload_bytes <= 0
        ):
            raise ValidationError("QueueConfig.max_payload_bytes 必须为正整数")
        if self.ack_tombstone_ttl is not None and (
            not isinstance(self.ack_tombstone_ttl, timedelta)
            or self.ack_tombstone_ttl.total_seconds() <= 0
        ):
            raise ValidationError("QueueConfig.ack_tombstone_ttl 必须为正数或 None")
        if self.auto_cleanup is not None and not isinstance(
            self.auto_cleanup, AutoCleanupConfig
        ):
            raise ValidationError("QueueConfig.auto_cleanup 必须是 AutoCleanupConfig 或 None")
        normalize_duration_seconds(
            self.handler_timeout, "QueueConfig.handler_timeout", allow_zero=False
        )
        if self.max_queue_size is not None and (
            isinstance(self.max_queue_size, bool)
            or not isinstance(self.max_queue_size, int)
            or self.max_queue_size <= 0
        ):
            raise ValidationError("QueueConfig.max_queue_size 必须为正整数")
        if self.inline_maintenance is not None and not isinstance(
            self.inline_maintenance, bool
        ):
            raise ValidationError("QueueConfig.inline_maintenance 必须为 bool 或 None")
        normalize_duration_seconds(
            self.inline_maintenance_interval,
            "QueueConfig.inline_maintenance_interval",
            allow_zero=True,
        )
        if self.rate_limit is not None and not isinstance(
            self.rate_limit, RateLimitConfig
        ):
            raise ValidationError("QueueConfig.rate_limit 必须是 RateLimitConfig 或 None")
        if self.max_concurrency is not None and (
            isinstance(self.max_concurrency, bool)
            or not isinstance(self.max_concurrency, int)
            or self.max_concurrency <= 0
        ):
            raise ValidationError("QueueConfig.max_concurrency 必须为正整数")


def validate_inline_maintenance_options(
    inline_maintenance: bool,
    inline_maintenance_interval: float | timedelta,
) -> float:
    """Validate broker-level inline maintenance flags and return interval seconds."""
    if not isinstance(inline_maintenance, bool):
        raise ValidationError("inline_maintenance 必须为 bool")
    seconds = normalize_duration_seconds(
        inline_maintenance_interval,
        "inline_maintenance_interval",
        allow_zero=True,
    )
    assert seconds is not None
    return seconds


def resolve_inline_maintenance_enabled(
    config: QueueConfig, *, default: bool
) -> bool:
    """Resolve effective inline maintenance toggle for a queue."""
    if config.inline_maintenance is not None:
        return config.inline_maintenance
    return default


def resolve_inline_maintenance_interval_seconds(
    config: QueueConfig, *, default_seconds: float
) -> float:
    """Resolve effective inline maintenance throttle interval in seconds."""
    if config.inline_maintenance_interval is not None:
        seconds = normalize_duration_seconds(
            config.inline_maintenance_interval,
            "QueueConfig.inline_maintenance_interval",
            allow_zero=True,
        )
        assert seconds is not None
        return seconds
    return default_seconds
