"""Official Prometheus metrics adapter for Taskqx (``taskqx[prometheus]``)."""

from __future__ import annotations

import math
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from itertools import pairwise
from typing import Any, TypeVar

try:
    from prometheus_client import REGISTRY, CollectorRegistry, Counter, Gauge, Histogram
except ImportError as exc:
    raise ModuleNotFoundError(
        "PrometheusMetricsSink requires optional dependency 'prometheus-client'. "
        "Install the extra with: pip install 'taskqx[prometheus]'",
        name=exc.name or "prometheus_client",
    ) from exc

from ..errors import ValidationError
from ..observability import (
    ALLOWED_METRIC_LABELS,
    filter_metric_labels,
    validate_default_metric_labels,
    validate_metric_label_names,
)

_PREFIX_PATTERN = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
_METRIC_SANITIZE_PATTERN = re.compile(r"[^a-zA-Z0-9_:]")
_CollectorT = TypeVar("_CollectorT")


class PrometheusMetricsSink:
    """``GaugeMetricsSink`` backed by ``prometheus_client`` with strict low-cardinality labels.

    Only ``backend``, ``namespace``, ``queue``, ``status``, and ``error_type``
    are accepted into Prometheus labels; high-cardinality dimensions such as
    ``message_id``, ``dedup_key``, or ``payload`` are rejected or filtered.
    """

    def __init__(
        self,
        *,
        registry: CollectorRegistry | None = None,
        prefix: str = "taskqx",
        backend: str = "",
        namespace: str = "",
        default_labels: Mapping[str, str] | None = None,
        label_names: Sequence[str] | None = None,
        histogram_buckets: Sequence[float] | None = None,
        strict_labels: bool = False,
    ) -> None:
        if not isinstance(prefix, str) or (prefix and not _PREFIX_PATTERN.match(prefix)):
            raise ValidationError(
                "Prometheus prefix 必须匹配 [a-zA-Z_:][a-zA-Z0-9_:]* 或为空"
            )
        if not isinstance(backend, str) or not isinstance(namespace, str):
            raise ValidationError("backend 与 namespace 必须为字符串")
        if not isinstance(strict_labels, bool):
            raise ValidationError("strict_labels 必须为 bool")
        resolved_label_names = (
            ALLOWED_METRIC_LABELS
            if label_names is None
            else validate_metric_label_names(label_names)
        )
        allowed_set = frozenset(resolved_label_names)
        defaults = validate_default_metric_labels(default_labels, allowed=allowed_set)
        if backend:
            if "backend" not in allowed_set:
                raise ValidationError("配置 backend 时 label_names 必须包含 'backend'")
            defaults.setdefault("backend", backend)
        if namespace:
            if "namespace" not in allowed_set:
                raise ValidationError("配置 namespace 时 label_names 必须包含 'namespace'")
            defaults.setdefault("namespace", namespace)
        buckets: tuple[float, ...] | None = None
        if histogram_buckets is not None:
            buckets = tuple(float(b) for b in histogram_buckets)
            if not buckets or any(not math.isfinite(b) or b <= 0 for b in buckets):
                raise ValidationError("histogram_buckets 必须为正有限数值")
            if any(a >= b for a, b in pairwise(buckets)):
                raise ValidationError("histogram_buckets 必须严格递增")

        self._registry = REGISTRY if registry is None else registry
        self._prefix = prefix
        self._labelnames = resolved_label_names
        self._allowed_set = allowed_set
        self._default_labels = defaults
        self._buckets = buckets
        self._strict_labels = strict_labels
        self._lock = threading.Lock()
        self._counters: dict[str, Counter] = {}
        self._histograms: dict[str, Histogram] = {}
        self._gauges: dict[str, Gauge] = {}

    @property
    def registry(self) -> CollectorRegistry:
        """Return the ``CollectorRegistry`` receiving metrics from this sink."""

        return self._registry

    def _metric_name(self, name: str) -> str:
        sanitized = _METRIC_SANITIZE_PATTERN.sub("_", name)
        full = f"{self._prefix}_{sanitized}" if self._prefix else sanitized
        if full and full[0].isdigit():
            full = f"_{full}"
        return full

    def _bound_labels(self, labels: Mapping[str, str]) -> dict[str, str]:
        filtered = filter_metric_labels(
            self._default_labels,
            labels,
            allowed=self._allowed_set,
            strict=self._strict_labels,
        )
        return {key: filtered.get(key, "") for key in self._labelnames}

    def _get_or_create(
        self,
        cache: dict[str, _CollectorT],
        factory: Callable[..., _CollectorT],
        name: str,
        kind: str,
        **extra_kwargs: Any,
    ) -> _CollectorT:
        metric_name = self._metric_name(name)
        with self._lock:
            collector = cache.get(metric_name)
            if collector is None:
                collector = factory(
                    metric_name,
                    f"Taskqx {kind} metric {name}",
                    labelnames=self._labelnames,
                    registry=self._registry,
                    **extra_kwargs,
                )
                cache[metric_name] = collector
            return collector

    def _bind(self, collector: Any, labels: Mapping[str, str]) -> Any:
        bound = self._bound_labels(labels)
        return collector.labels(**bound) if self._labelnames else collector

    async def increment(self, name: str, value: int = 1, **labels: str) -> None:
        counter = self._get_or_create(self._counters, Counter, name, "counter")
        self._bind(counter, labels).inc(value)

    async def observe(self, name: str, value: float, **labels: str) -> None:
        kwargs: dict[str, Any] = (
            {"buckets": self._buckets} if self._buckets is not None else {}
        )
        histogram = self._get_or_create(
            self._histograms, Histogram, name, "histogram", **kwargs
        )
        self._bind(histogram, labels).observe(float(value))

    async def gauge(self, name: str, value: float, **labels: str) -> None:
        gauge = self._get_or_create(self._gauges, Gauge, name, "gauge")
        self._bind(gauge, labels).set(float(value))
