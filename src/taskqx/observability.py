"""可替换的指标与结构化生命周期事件。"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Protocol

from .errors import ValidationError
from .middleware import Middleware
from .types import TaskMessage, utc_now

logger = logging.getLogger(__name__)
_GAUGE_METRICS = frozenset(
    {"queue_ready", "queue_leased", "queue_delayed", "worker_in_flight"}
)
ALLOWED_METRIC_LABELS: Final[tuple[str, ...]] = (
    "backend",
    "namespace",
    "queue",
    "status",
    "error_type",
)
_ALLOWED_METRIC_LABEL_SET: Final[frozenset[str]] = frozenset(ALLOWED_METRIC_LABELS)


def validate_metric_label_names(label_names: Iterable[str]) -> tuple[str, ...]:
    """Validate a custom label-name tuple against the low-cardinality allowlist."""

    if isinstance(label_names, (str, bytes)):
        raise ValidationError("label_names 必须是标签名称序列")
    names = tuple(label_names)
    if len(set(names)) != len(names):
        raise ValidationError("label_names 不能包含重复标签")
    for name in names:
        if not isinstance(name, str) or name not in _ALLOWED_METRIC_LABEL_SET:
            raise ValidationError(
                f"不允许高基数或未授权的指标标签 {name!r}；仅允许 {ALLOWED_METRIC_LABELS}"
            )
    return names


def validate_default_metric_labels(
    labels: Mapping[str, str] | None,
    *,
    allowed: Iterable[str] = ALLOWED_METRIC_LABELS,
) -> dict[str, str]:
    """Validate default low-cardinality labels at adapter construction time."""

    if labels is None:
        return {}
    if not isinstance(labels, Mapping):
        raise ValidationError("default_labels 必须是 Mapping")
    allowed_set = frozenset(allowed)
    clean: dict[str, str] = {}
    for key, val in labels.items():
        if not isinstance(key, str) or key not in _ALLOWED_METRIC_LABEL_SET:
            raise ValidationError(
                f"不允许高基数或未授权的指标标签 {key!r}；仅允许 {ALLOWED_METRIC_LABELS}"
            )
        if key not in allowed_set:
            raise ValidationError(f"default_labels 中的标签 {key!r} 未包含在 label_names 中")
        if not isinstance(val, str):
            raise ValidationError(f"指标标签 {key!r} 的值必须为字符串")
        clean[key] = val
    return clean


def filter_metric_labels(
    defaults: Mapping[str, str],
    labels: Mapping[str, str],
    *,
    allowed: frozenset[str] = _ALLOWED_METRIC_LABEL_SET,
    strict: bool = False,
) -> dict[str, str]:
    """Keep only allowlisted low-cardinality labels for external metric sinks."""

    result = dict(defaults)
    for key, val in labels.items():
        if key not in allowed:
            if strict:
                raise ValidationError(
                    f"不允许高基数或未授权的指标标签 {key!r}；仅允许 {ALLOWED_METRIC_LABELS}"
                )
            continue
        result[key] = str(val)
    return result


class EventSink(Protocol):
    async def emit(self, event: TaskqxEvent) -> None: ...


class MetricsSink(Protocol):
    """v0.2-compatible metrics contract."""

    async def increment(self, name: str, value: int = 1, **labels: str) -> None: ...
    async def observe(self, name: str, value: float, **labels: str) -> None: ...


class GaugeMetricsSink(MetricsSink, Protocol):
    """Optional v0.3 extension for instantaneous queue measurements."""

    async def gauge(self, name: str, value: float, **labels: str) -> None: ...


@dataclass(frozen=True, slots=True)
class TaskqxEvent:
    """Stable v0.3 event delivered to :class:`EventSink`."""

    event_name: str
    timestamp: datetime
    queue: str
    message_id: str
    delivery_id: str | None = None
    consumer_id: str | None = None
    attempt: int | None = None
    status: str | None = None
    reason: str | None = None
    error_type: str | None = None
    backend: str | None = None
    serializer_name: str | None = None
    serializer_version: str | None = None

    @property
    def name(self) -> str:
        """Convenience spelling for consumers shared with legacy middleware."""
        return self.event_name


@dataclass(frozen=True, slots=True)
class BrokerEvent:
    """v0.2 middleware event shape, kept source- and positional-compatible."""

    name: str
    timestamp: datetime
    queue: str
    message_id: str
    status: str | None = None
    delivery_id: str | None = None
    attempt: int | None = None
    consumer_id: str | None = None
    reason: str | None = None
    serializer_name: str | None = None
    serializer_version: str | None = None
    error_type: str | None = None
    backend: str | None = None

    @property
    def event_name(self) -> str:
        return self.name


def queue_wait_seconds(claimed_at: datetime, message: TaskMessage) -> float:
    """Compute non-negative queue wait seconds from readiness to claim."""
    ready_at = (
        message.available_at
        if message.available_at is not None and message.available_at > message.created_at
        else message.created_at
    )
    return max(0.0, float((claimed_at - ready_at).total_seconds()))


async def metric(
    metrics: MetricsSink | None, name: str, value: float = 1, **labels: str
) -> None:
    if metrics is None:
        return
    try:
        gauge = getattr(metrics, "gauge", None)
        if name in _GAUGE_METRICS and callable(gauge):
            await gauge(name, value, **labels)
        elif isinstance(value, int) and not isinstance(value, bool):
            await metrics.increment(name, value, **labels)
        else:
            await metrics.observe(name, value, **labels)
    except Exception:
        logger.exception("taskqx metrics sink failed", extra={"metric": name})


async def event(
    middleware: Middleware,
    name: str,
    message: TaskMessage,
    *,
    status: str | None = None,
    delivery: Any | None = None,
    delivery_id: str | None = None,
    consumer_id: str | None = None,
    attempt: int | None = None,
    reason: str | None = None,
    error_type: str | None = None,
    backend: str | None = None,
    event_sink: EventSink | None = None,
    serializer_name: str | None = None,
    serializer_version: str | None = None,
) -> None:
    delivery_id = (
        getattr(delivery, "delivery_id", None) if delivery is not None else delivery_id
    )
    consumer_id = (
        getattr(delivery, "consumer_id", None) if delivery is not None else consumer_id
    )
    attempt = getattr(delivery, "attempt", None) if delivery is not None else attempt
    item = TaskqxEvent(
        event_name=name,
        timestamp=utc_now(),
        queue=message.queue,
        message_id=message.id,
        delivery_id=delivery_id,
        consumer_id=consumer_id,
        attempt=attempt,
        status=status,
        reason=reason,
        error_type=error_type,
        backend=backend,
        serializer_name=serializer_name,
        serializer_version=serializer_version,
    )
    await _publish_event(middleware, item, event_sink=event_sink)


async def queue_event(
    middleware: Middleware,
    name: str,
    queue: str,
    *,
    status: str | None = None,
    reason: str | None = None,
    backend: str | None = None,
    event_sink: EventSink | None = None,
) -> None:
    """Publish a queue-level lifecycle event to Middleware and EventSink."""

    item = TaskqxEvent(
        event_name=name,
        timestamp=utc_now(),
        queue=queue,
        message_id="",
        status=status,
        reason=reason,
        backend=backend,
    )
    await _publish_event(middleware, item, event_sink=event_sink)


async def _publish_event(
    middleware: Middleware,
    item: TaskqxEvent,
    *,
    event_sink: EventSink | None = None,
) -> None:
    await middleware.emit(
        "event",
        BrokerEvent(
            item.event_name,
            item.timestamp,
            item.queue,
            item.message_id,
            item.status,
            item.delivery_id,
            item.attempt,
            item.consumer_id,
            item.reason,
            item.serializer_name,
            item.serializer_version,
            item.error_type,
            item.backend,
        ),
    )
    if event_sink is not None:
        try:
            await event_sink.emit(item)
        except Exception:
            logger.exception(
                "taskqx event sink failed", extra={"event": item.event_name}
            )
