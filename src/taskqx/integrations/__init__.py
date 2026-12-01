"""Optional third-party observability integrations (lazy-loaded)."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .otel import OpenTelemetryMetricsSink, OpenTelemetryMiddleware
    from .prometheus import PrometheusMetricsSink

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "PrometheusMetricsSink": (".prometheus", "PrometheusMetricsSink"),
    "OpenTelemetryMiddleware": (".otel", "OpenTelemetryMiddleware"),
    "OpenTelemetryMetricsSink": (".otel", "OpenTelemetryMetricsSink"),
}

__all__ = [
    "OpenTelemetryMetricsSink",
    "OpenTelemetryMiddleware",
    "PrometheusMetricsSink",
]


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    module = import_module(module_name, __name__)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value
