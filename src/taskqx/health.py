"""Structured, backend-neutral diagnostic results."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

from .config import normalize_duration_seconds
from .errors import ValidationError

HealthStatus = Literal["ok", "warning", "error"]
DEFAULT_SCHEDULER_STALE_AFTER = timedelta(seconds=30)


@dataclass(frozen=True, slots=True)
class SchedulerHeartbeat:
    """Persisted metadata from the most recent successful scheduler tick."""

    instance_id: str
    last_tick_at: datetime
    duration_seconds: float
    processed_count: int


def resolve_scheduler_thresholds(
    *,
    default_stale_after: float,
    default_error_after: float | None,
    stale_after: float | timedelta | None,
    error_after: float | timedelta | None,
) -> tuple[float, float | None]:
    """Validate and resolve per-call scheduler probe thresholds."""

    stale_seconds = normalize_duration_seconds(
        stale_after, "scheduler_stale_after", allow_zero=False
    )
    error_seconds = normalize_duration_seconds(
        error_after, "scheduler_error_after", allow_zero=False
    )
    effective_error = default_error_after if error_seconds is None else error_seconds
    if stale_seconds is None:
        effective_stale = (
            min(default_stale_after, effective_error)
            if effective_error is not None
            else default_stale_after
        )
    else:
        effective_stale = stale_seconds
    if effective_error is not None and effective_error < effective_stale:
        raise ValidationError(
            "scheduler_error_after 必须大于等于 scheduler_stale_after"
        )
    return effective_stale, effective_error


def scheduler_health_check(
    heartbeat: SchedulerHeartbeat | None,
    *,
    now: datetime | None,
    stale_after: float,
    error_after: float | None,
) -> HealthCheck:
    """Evaluate read-only scheduler liveness from persisted heartbeat metadata."""

    if heartbeat is None:
        return HealthCheck("scheduler", "ok", "no scheduler heartbeat recorded")
    assert now is not None
    age_seconds = max(0.0, (now - heartbeat.last_tick_at).total_seconds())
    summary = (
        f"instance={heartbeat.instance_id} age={age_seconds:.3f}s "
        f"duration={heartbeat.duration_seconds:.3f}s processed={heartbeat.processed_count}"
    )
    if error_after is not None and age_seconds > error_after:
        return HealthCheck(
            "scheduler", "error", f"stale ({summary}; threshold={error_after:g}s)"
        )
    if age_seconds > stale_after:
        return HealthCheck(
            "scheduler", "warning", f"stale ({summary}; threshold={stale_after:g}s)"
        )
    return HealthCheck("scheduler", "ok", summary)


@dataclass(frozen=True, slots=True)
class HealthCheck:
    """One non-mutating diagnostic check performed by a broker."""

    name: str
    status: HealthStatus
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class HealthReport:
    """The diagnostic result returned by :meth:`TaskBroker.health_check`."""

    healthy: bool
    backend: str
    namespace: str | None
    checks: tuple[HealthCheck, ...]
