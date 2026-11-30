"""Official OpenTelemetry tracing & metrics adapters for Taskqx (``taskqx[otel]``)."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable, Mapping
from dataclasses import replace
from typing import Any

try:
    from opentelemetry import metrics as otel_metrics
    from opentelemetry import trace as otel_trace
    from opentelemetry.metrics import (
        Counter,
        Histogram,
        Meter,
        MeterProvider,
        Observation,
    )
    from opentelemetry.propagators.textmap import TextMapPropagator
    from opentelemetry.trace import SpanKind, Status, StatusCode, TracerProvider
    from opentelemetry.trace.propagation.tracecontext import (
        TraceContextTextMapPropagator,
    )
except ImportError as exc:
    raise ModuleNotFoundError(
        "OpenTelemetry adapters require optional dependencies 'opentelemetry-api' "
        "and 'opentelemetry-sdk'. Install the extra with: pip install 'taskqx[otel]'",
        name=exc.name or "opentelemetry",
    ) from exc

from ..errors import ValidationError
from ..middleware import (
    AroundHandleInterceptor,
    HandleContext,
    HandleNext,
    Middleware,
    SubmitInterceptor,
)
from ..observability import filter_metric_labels, validate_default_metric_labels
from ..types import SubmitRequest


class OpenTelemetryMiddleware(Middleware):
    """Middleware enabling automatic W3C Trace Context propagation and CONSUMER spans.

    Can be passed directly as ``middleware=...`` on ``SQLiteBroker`` /
    ``RedisBroker`` or attached to an existing :class:`Middleware` via
    :meth:`install`.
    """

    def __init__(
        self,
        *,
        tracer_provider: TracerProvider | None = None,
        tracer_name: str = "taskqx",
        propagator: TextMapPropagator | None = None,
        backend: str | None = None,
        namespace: str | None = None,
        producer_span: bool | None = None,
        fail_fast: bool = False,
        submit_interceptors: Iterable[SubmitInterceptor] = (),
        around_handle: Iterable[AroundHandleInterceptor] = (),
    ) -> None:
        if not isinstance(tracer_name, str) or not tracer_name.strip():
            raise ValidationError("tracer_name 必须为非空字符串")
        if producer_span is not None and not isinstance(producer_span, bool):
            raise ValidationError("producer_span 必须为 bool 或 None")
        self._tracer = (
            tracer_provider.get_tracer(tracer_name)
            if tracer_provider is not None
            else otel_trace.get_tracer(tracer_name)
        )
        self._propagator = (
            propagator if propagator is not None else TraceContextTextMapPropagator()
        )
        self._backend = backend
        self._namespace = namespace
        self._producer_span = producer_span
        super().__init__(
            fail_fast=fail_fast,
            submit_interceptors=(self.submit_interceptor, *submit_interceptors),
            around_handle=(self.around_handle, *around_handle),
        )

    def install(self, middleware: Middleware) -> Middleware:
        """Register OTel submit & around_handle interceptors on an existing Middleware."""

        if not isinstance(middleware, Middleware):
            raise ValidationError("middleware 必须是 Middleware 实例")
        middleware.add_submit_interceptor(self.submit_interceptor)
        middleware.add_around_handle(self.around_handle)
        return middleware

    def submit_interceptor(self, request: SubmitRequest) -> SubmitRequest:
        """Inject W3C ``traceparent`` / ``tracestate`` into ``SubmitRequest.metadata``."""

        active_valid = otel_trace.get_current_span().get_span_context().is_valid
        should_create_producer = (self._producer_span is True) or (
            self._producer_span is None and not active_valid
        )
        carrier: dict[str, str] = {}
        if should_create_producer:
            attributes: dict[str, Any] = {
                "messaging.system": "taskqx",
                "messaging.operation.name": "publish",
                "messaging.destination.name": request.queue,
                "taskqx.queue": request.queue,
            }
            if self._backend:
                attributes["taskqx.backend"] = self._backend
            if self._namespace:
                attributes["taskqx.namespace"] = self._namespace
            with self._tracer.start_as_current_span(
                f"{request.queue} publish",
                kind=SpanKind.PRODUCER,
                attributes=attributes,
            ) as span:
                self._propagator.inject(carrier)
                span.set_status(Status(StatusCode.OK))
        else:
            self._propagator.inject(carrier)

        if not carrier:
            return request
        updated_meta = dict(request.metadata or {})
        updated_meta.update(carrier)
        return replace(request, metadata=updated_meta)

    async def around_handle(
        self, context: HandleContext, call_next: HandleNext
    ) -> None:
        """Extract trace context and wrap handler execution in a ``CONSUMER`` span."""

        carrier = {
            key: value
            for key, value in context.metadata.items()
            if isinstance(key, str) and isinstance(value, str)
        }
        parent_ctx = self._propagator.extract(carrier=carrier)
        attributes: dict[str, Any] = {
            "messaging.system": "taskqx",
            "messaging.operation.name": "process",
            "messaging.destination.name": context.queue,
            "messaging.message.id": context.message_id,
            "taskqx.queue": context.queue,
            "taskqx.attempt": context.attempt,
            "taskqx.delivery_id": context.delivery_id,
            "taskqx.consumer_id": context.consumer_id,
        }
        if self._backend:
            attributes["taskqx.backend"] = self._backend
        if self._namespace:
            attributes["taskqx.namespace"] = self._namespace
        with self._tracer.start_as_current_span(
            f"{context.queue} process",
            context=parent_ctx,
            kind=SpanKind.CONSUMER,
            attributes=attributes,
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            try:
                await call_next()
            except BaseException as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc) or type(exc).__name__))
                span.set_attribute("error.type", type(exc).__name__)
                raise
            else:
                span.set_status(Status(StatusCode.OK))


class OpenTelemetryMetricsSink:
    """``GaugeMetricsSink`` backed by OpenTelemetry Metrics with low-cardinality labels."""

    def __init__(
        self,
        *,
        meter_provider: MeterProvider | None = None,
        meter_name: str = "taskqx",
        prefix: str = "taskqx",
        backend: str = "",
        namespace: str = "",
        default_labels: Mapping[str, str] | None = None,
        strict_labels: bool = False,
    ) -> None:
        if not isinstance(meter_name, str) or not meter_name.strip():
            raise ValidationError("meter_name 必须为非空字符串")
        if not isinstance(prefix, str):
            raise ValidationError("prefix 必须为字符串")
        if not isinstance(backend, str) or not isinstance(namespace, str):
            raise ValidationError("backend 与 namespace 必须为字符串")
        if not isinstance(strict_labels, bool):
            raise ValidationError("strict_labels 必须为 bool")
        defaults = validate_default_metric_labels(default_labels)
        if backend:
            defaults.setdefault("backend", backend)
        if namespace:
            defaults.setdefault("namespace", namespace)

        self._meter: Meter = (
            meter_provider.get_meter(meter_name)
            if meter_provider is not None
            else otel_metrics.get_meter(meter_name)
        )
        self._prefix = prefix.strip(".")
        self._default_labels = defaults
        self._strict_labels = strict_labels
        self._lock = threading.Lock()
        self._counters: dict[str, Counter] = {}
        self._histograms: dict[str, Histogram] = {}
        self._gauges: dict[str, Callable[[float, dict[str, str]], None]] = {}
        self._observable_values: dict[
            str, dict[tuple[tuple[str, str], ...], float]
        ] = {}

    def _instrument_name(self, name: str) -> str:
        return f"{self._prefix}.{name}" if self._prefix else name

    def _attributes(self, labels: Mapping[str, str]) -> dict[str, str]:
        filtered = filter_metric_labels(
            self._default_labels, labels, strict=self._strict_labels
        )
        return {key: val for key, val in filtered.items() if val}

    def _get_counter(self, name: str) -> Counter:
        instrument_name = self._instrument_name(name)
        with self._lock:
            counter = self._counters.get(instrument_name)
            if counter is None:
                counter = self._meter.create_counter(
                    instrument_name,
                    description=f"Taskqx counter metric {name}",
                )
                self._counters[instrument_name] = counter
            return counter

    def _get_histogram(self, name: str) -> Histogram:
        instrument_name = self._instrument_name(name)
        with self._lock:
            histogram = self._histograms.get(instrument_name)
            if histogram is None:
                unit = "s" if name.endswith("_duration") else ""
                histogram = self._meter.create_histogram(
                    instrument_name,
                    unit=unit,
                    description=f"Taskqx histogram metric {name}",
                )
                self._histograms[instrument_name] = histogram
            return histogram

    def _get_gauge_setter(
        self, name: str
    ) -> Callable[[float, dict[str, str]], None]:
        instrument_name = self._instrument_name(name)
        with self._lock:
            setter = self._gauges.get(instrument_name)
            if setter is None:
                create_gauge = getattr(self._meter, "create_gauge", None)
                if callable(create_gauge):
                    sync_gauge = create_gauge(
                        instrument_name,
                        description=f"Taskqx gauge metric {name}",
                    )

                    def _set_sync_gauge(val: float, attrs: dict[str, str]) -> None:
                        sync_gauge.set(val, attributes=attrs)

                    setter = _set_sync_gauge
                else:
                    values = self._observable_values.setdefault(instrument_name, {})

                    def _callback(_options: Any) -> list[Observation]:
                        with self._lock:
                            snapshot = list(values.items())
                        return [
                            Observation(val, dict(attr_items))
                            for attr_items, val in snapshot
                        ]

                    self._meter.create_observable_gauge(
                        instrument_name,
                        callbacks=[_callback],
                        description=f"Taskqx gauge metric {name}",
                    )

                    def _set_observable(val: float, attrs: dict[str, str]) -> None:
                        key = tuple(sorted(attrs.items()))
                        with self._lock:
                            values[key] = val

                    setter = _set_observable
                self._gauges[instrument_name] = setter
            return setter

    async def increment(self, name: str, value: int = 1, **labels: str) -> None:
        attrs = self._attributes(labels)
        self._get_counter(name).add(value, attributes=attrs)

    async def observe(self, name: str, value: float, **labels: str) -> None:
        attrs = self._attributes(labels)
        self._get_histogram(name).record(float(value), attributes=attrs)

    async def gauge(self, name: str, value: float, **labels: str) -> None:
        attrs = self._attributes(labels)
        self._get_gauge_setter(name)(float(value), attrs)
