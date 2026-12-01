"""Seam 4 tests for OpenTelemetryMiddleware and OpenTelemetryMetricsSink."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from opentelemetry import trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode, TraceState
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from taskqx import (
    ConsumerOptions,
    Middleware,
    OpenTelemetryMetricsSink,
    OpenTelemetryMiddleware,
    RedisBroker,
    RejectMessage,
    RetryableError,
    RetryPolicy,
    SQLiteBroker,
    TaskMessage,
    ValidationError,
)

Broker = SQLiteBroker | RedisBroker


@pytest.fixture(params=("sqlite", pytest.param("redis", marks=pytest.mark.redis)))
async def backend_name(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _open_broker(
    backend: str,
    tmp_path: Path,
    *,
    middleware: Middleware | None = None,
    metrics: Any = None,
) -> tuple[Broker, str | None]:
    if backend == "sqlite":
        broker: Broker = SQLiteBroker(
            tmp_path / f"otel-{uuid4()}.db",
            middleware=middleware,
            metrics=metrics,
        )
        await broker.start()
        return broker, None

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-otel-{uuid4()}"
    broker = RedisBroker.from_url(
        namespace=namespace,
        middleware=middleware,
        metrics=metrics,
        pending_recovery_seconds=0.0,
    )
    await broker.start()
    return broker, namespace


async def _close_broker(broker: Broker, namespace: str | None) -> None:
    await broker.close()
    if namespace is None:
        return
    from redis.asyncio import Redis

    cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    try:
        keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
        if keys:
            await cleanup.delete(*keys)
    finally:
        await cleanup.aclose()


def _metric_points(
    reader: InMemoryMetricReader,
) -> dict[str, list[tuple[float | int, dict[str, str]]]]:
    data = reader.get_metrics_data()
    points: dict[str, list[tuple[float | int, dict[str, str]]]] = {}
    if data is None:
        return points
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                bucket = points.setdefault(metric.name, [])
                for point in metric.data.data_points:
                    attrs = {
                        str(k): str(v) for k, v in (point.attributes or {}).items()
                    }
                    raw_value = getattr(point, "value", None)
                    value: float | int = (
                        raw_value
                        if isinstance(raw_value, (int, float))
                        else int(getattr(point, "count", 0))
                    )
                    bucket.append((value, attrs))
    return points


@pytest.mark.asyncio
async def test_otel_middleware_propagates_trace_context_and_records_spans_e2e(
    backend_name: str,
    tmp_path: Path,
) -> None:
    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = tracer_provider.get_tracer("test-app")

    otel = OpenTelemetryMiddleware(
        tracer_provider=tracer_provider,
        backend=backend_name,
        namespace="prod" if backend_name == "redis" else None,
    )
    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=otel)
    try:
        # 1. With an active outer producer span (including tracestate propagation).
        upstream_ctx = TraceContextTextMapPropagator().extract(
            {
                "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                "tracestate": "vendor=alpha",
            }
        )
        with tracer.start_as_current_span(
            "api.checkout", context=upstream_ctx, kind=SpanKind.PRODUCER
        ) as producer_span:
            producer_ctx = producer_span.get_span_context()
            submitted_with_parent = await broker.submit(
                queue="orders",
                payload={"secret": "card-9999"},
                metadata={"tenant": "acme"},
            )

        persisted = await broker.inspect_message(submitted_with_parent.message_id)
        assert persisted is not None
        assert persisted.metadata["tenant"] == "acme"
        assert "traceparent" in persisted.metadata
        assert persisted.metadata.get("tracestate") == "vendor=alpha"
        extracted_ctx = TraceContextTextMapPropagator().extract(
            {k: str(v) for k, v in persisted.metadata.items()}
        )
        extracted_span_ctx = trace.get_current_span(extracted_ctx).get_span_context()
        assert extracted_span_ctx.trace_id == producer_ctx.trace_id
        assert extracted_span_ctx.span_id == producer_ctx.span_id
        assert isinstance(extracted_span_ctx.trace_state, TraceState)
        assert extracted_span_ctx.trace_state.get("vendor") == "alpha"

        # 2. Without an outer span -> OpenTelemetryMiddleware creates a PRODUCER span automatically.
        submitted_auto = await broker.submit(
            queue="orders",
            payload={"secret": "auto-secret"},
        )

        processed = asyncio.Event()
        seen_count = 0

        async def handler(message: TaskMessage) -> None:
            nonlocal seen_count
            with tracer.start_as_current_span("db.write"):
                seen_count += 1
                if seen_count == 2:
                    processed.set()

        worker = broker.worker(
            "orders",
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(processed.wait(), timeout=2.0)
            for _ in range(100):
                if (await broker.inspect("orders")).acked_total == 2:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()
    finally:
        await _close_broker(broker, namespace)
        tracer_provider.shutdown()

    spans = exporter.get_finished_spans()
    consumer_spans = [s for s in spans if s.kind == SpanKind.CONSUMER]
    assert len(consumer_spans) == 2

    first_consumer = next(
        s
        for s in consumer_spans
        if (s.attributes or {}).get("messaging.message.id")
        == submitted_with_parent.message_id
    )
    assert first_consumer.context.trace_id == producer_ctx.trace_id
    assert first_consumer.parent is not None
    assert first_consumer.parent.span_id == producer_ctx.span_id
    assert first_consumer.status.status_code == StatusCode.OK
    assert (first_consumer.attributes or {}).get("messaging.destination.name") == "orders"

    # Child span created inside handler shares consumer span as parent.
    child_spans = [s for s in spans if s.name == "db.write"]
    assert len(child_spans) == 2
    assert any(
        child.parent is not None
        and child.parent.span_id == first_consumer.context.span_id
        and child.context.trace_id == producer_ctx.trace_id
        for child in child_spans
    )

    # Second submission created an automatic PRODUCER span linked to the second CONSUMER span.
    second_consumer = next(
        s
        for s in consumer_spans
        if (s.attributes or {}).get("messaging.message.id") == submitted_auto.message_id
    )
    auto_producers = [
        s
        for s in spans
        if s.kind == SpanKind.PRODUCER and s.name == "orders publish"
    ]
    assert len(auto_producers) == 1
    assert second_consumer.context.trace_id == auto_producers[0].context.trace_id
    assert second_consumer.parent is not None
    assert second_consumer.parent.span_id == auto_producers[0].context.span_id

    # Sensitive payload must never leak into span attributes or events.
    for span in spans:
        attrs_text = repr(dict(span.attributes or {}))
        assert "card-9999" not in attrs_text
        assert "auto-secret" not in attrs_text


@pytest.mark.asyncio
async def test_otel_middleware_does_not_emit_producer_span_when_submit_validation_fails(
    tmp_path: Path,
) -> None:
    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    otel = OpenTelemetryMiddleware(tracer_provider=tracer_provider)

    async with SQLiteBroker(
        tmp_path / "otel-validation.db", middleware=otel
    ) as broker:
        with pytest.raises(ValidationError):
            await broker.submit(queue="jobs", payload={"x": 1}, max_attempts=0)
        with pytest.raises(ValidationError):
            await broker.submit(queue="bad queue", payload={"x": 1})
    tracer_provider.shutdown()
    assert exporter.get_finished_spans() == ()


@pytest.mark.asyncio
async def test_otel_middleware_records_error_status_and_preserves_worker_semantics(
    tmp_path: Path,
) -> None:
    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))

    base_middleware = Middleware()
    otel = OpenTelemetryMiddleware(tracer_provider=tracer_provider)
    otel.install(base_middleware)

    async with SQLiteBroker(
        tmp_path / "otel-errors.db", middleware=base_middleware
    ) as broker:
        attempts = 0

        async def handler(message: TaskMessage) -> None:
            nonlocal attempts
            kind = message.payload["kind"]
            if kind == "retry_then_ok":
                attempts += 1
                if attempts == 1:
                    raise RetryableError("transient glitch")
                return
            if kind == "reject":
                raise RejectMessage("bad schema")
            if kind == "timeout":
                await asyncio.Event().wait()

        worker = broker.worker(
            "jobs",
            handler,
            concurrency=1,
            handler_timeout=0.03,
            retry_policy=RetryPolicy(max_attempts=2),
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await broker.submit(queue="jobs", payload={"kind": "retry_then_ok"})
            await broker.submit(queue="jobs", payload={"kind": "reject"})
            await broker.submit(queue="jobs", payload={"kind": "timeout"})
            for _ in range(300):
                stats = await broker.inspect("jobs")
                if stats.acked_total == 1 and stats.dead_letters == 2:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()
    tracer_provider.shutdown()

    consumer_spans = [
        s for s in exporter.get_finished_spans() if s.kind == SpanKind.CONSUMER
    ]
    error_spans = [
        s for s in consumer_spans if s.status.status_code == StatusCode.ERROR
    ]
    ok_spans = [s for s in consumer_spans if s.status.status_code == StatusCode.OK]
    assert len(ok_spans) == 1
    assert len(error_spans) == 4  # 1 RetryableError + 1 RejectMessage + 2 timeouts
    error_types = {(s.attributes or {}).get("error.type") for s in error_spans}
    assert error_types == {"RetryableError", "RejectMessage", "HandlerTimeoutError"}
    assert all(len(s.events) == 1 and s.events[0].name == "exception" for s in error_spans)


@pytest.mark.asyncio
async def test_otel_metrics_sink_records_sli_and_enforces_low_cardinality_labels(
    tmp_path: Path,
) -> None:
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    with pytest.raises(ValidationError):
        OpenTelemetryMetricsSink(
            meter_provider=meter_provider, default_labels={"message_id": "m-1"}
        )

    sink = OpenTelemetryMetricsSink(
        meter_provider=meter_provider,
        backend="sqlite",
        namespace="local",
    )
    async with SQLiteBroker(tmp_path / "otel-metrics.db", metrics=sink) as broker:
        processed = asyncio.Event()

        async def handler(_msg: TaskMessage) -> None:
            processed.set()

        await broker.submit(
            queue="jobs",
            payload={"secret": "no-leak"},
            dedup_scope="s",
            dedup_key="dk-1",
            dedup_ttl=timedelta(seconds=60),
        )
        worker = broker.worker(
            "jobs",
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(processed.wait(), timeout=2.0)
            for _ in range(100):
                if (await broker.inspect("jobs")).acked_total == 1:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()

    await sink.increment(
        "custom_total",
        2,
        queue="jobs",
        status="ok",
        message_id="m-secret",
        dedup_key="dk-secret",
        payload="secret-payload",
    )

    points = _metric_points(reader)
    assert "taskqx.submitted_total" in points
    assert "taskqx.claimed_total" in points
    assert "taskqx.acked_total" in points
    assert "taskqx.queue_wait_duration" in points
    assert "taskqx.processing_duration" in points
    assert "taskqx.worker_in_flight" in points
    assert points["taskqx.worker_in_flight"][-1][0] == 0.0

    for metric_points in points.values():
        for _, attrs in metric_points:
            assert set(attrs) <= {
                "backend",
                "namespace",
                "queue",
                "status",
                "error_type",
            }
            assert "m-secret" not in attrs.values()
            assert "dk-secret" not in attrs.values()
            assert "secret-payload" not in attrs.values()

    strict_sink = OpenTelemetryMetricsSink(
        meter_provider=meter_provider, strict_labels=True
    )
    with pytest.raises(ValidationError):
        await strict_sink.increment("x", 1, message_id="m-1")
    meter_provider.shutdown()
