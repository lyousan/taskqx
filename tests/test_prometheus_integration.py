"""Seam 4 tests for PrometheusMetricsSink with injectable CollectorRegistry."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from prometheus_client import CollectorRegistry, generate_latest

from taskqx import (
    ConsumerOptions,
    PrometheusMetricsSink,
    RedisBroker,
    SQLiteBroker,
    TaskMessage,
    ValidationError,
)


def _sample_label_keys(registry: CollectorRegistry) -> set[str]:
    keys: set[str] = set()
    for family in registry.collect():
        for sample in family.samples:
            keys.update(sample.labels.keys())
    return keys


@pytest.mark.asyncio
async def test_prometheus_sink_collects_end_to_end_sli_metrics_with_low_cardinality_labels(
    tmp_path: Path,
) -> None:
    registry = CollectorRegistry()
    sink = PrometheusMetricsSink(
        registry=registry,
        backend="sqlite",
        namespace="local",
    )
    assert sink.registry is registry

    async with SQLiteBroker(
        tmp_path / "prom-e2e.db",
        metrics=sink,
    ) as broker:
        processed = asyncio.Event()

        async def handler(_msg: TaskMessage) -> None:
            processed.set()

        await broker.submit(
            queue="emails",
            payload={"secret": "never-in-labels"},
            dedup_scope="s",
            dedup_key="dedup-never-in-labels",
            dedup_ttl=timedelta(seconds=60),
        )
        await asyncio.sleep(0.02)

        worker = broker.worker(
            "emails",
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await asyncio.wait_for(processed.wait(), timeout=2.0)
            for _ in range(100):
                if (await broker.inspect("emails")).acked_total == 1:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()

        await broker.scheduler(instance_id="prom-sched").tick()

    queue_labels = {
        "backend": "sqlite",
        "namespace": "local",
        "queue": "emails",
        "status": "",
        "error_type": "",
    }
    global_labels = {
        "backend": "sqlite",
        "namespace": "local",
        "queue": "",
        "status": "",
        "error_type": "",
    }

    assert registry.get_sample_value("taskqx_submitted_total", queue_labels) == 1.0
    assert registry.get_sample_value("taskqx_claimed_total", queue_labels) == 1.0
    assert registry.get_sample_value("taskqx_acked_total", queue_labels) == 1.0
    assert registry.get_sample_value("taskqx_worker_in_flight", queue_labels) == 0.0
    assert registry.get_sample_value("taskqx_queue_ready", queue_labels) == 0.0
    assert registry.get_sample_value("taskqx_queue_leased", queue_labels) == 0.0
    assert registry.get_sample_value("taskqx_queue_delayed", queue_labels) == 0.0
    assert (
        registry.get_sample_value("taskqx_queue_wait_duration_count", queue_labels)
        == 1.0
    )
    wait_sum = registry.get_sample_value("taskqx_queue_wait_duration_sum", queue_labels)
    assert wait_sum is not None and wait_sum >= 0.01
    assert (
        registry.get_sample_value("taskqx_processing_duration_count", queue_labels)
        == 1.0
    )
    assert (
        registry.get_sample_value("taskqx_scheduler_ticks_total", global_labels) == 1.0
    )
    assert (
        registry.get_sample_value("taskqx_scheduler_tick_duration_count", global_labels)
        == 1.0
    )

    # Confirm strict low-cardinality label set in Prometheus text exposition.
    exposed_label_keys = _sample_label_keys(registry) - {"le"}
    assert exposed_label_keys <= {
        "backend",
        "namespace",
        "queue",
        "status",
        "error_type",
    }
    rendered = generate_latest(registry).decode("utf-8")
    assert "never-in-labels" not in rendered
    assert "dedup-never-in-labels" not in rendered


@pytest.mark.asyncio
async def test_prometheus_sink_forbids_high_cardinality_labels() -> None:
    registry = CollectorRegistry()
    with pytest.raises(ValidationError):
        PrometheusMetricsSink(registry=registry, default_labels={"message_id": "m-1"})
    with pytest.raises(ValidationError):
        PrometheusMetricsSink(registry=registry, default_labels={"dedup_key": "k-1"})
    with pytest.raises(ValidationError):
        PrometheusMetricsSink(registry=registry, default_labels={"payload": "secret"})
    with pytest.raises(ValidationError):
        PrometheusMetricsSink(registry=registry, label_names=["queue", "message_id"])

    # Default mode strips high-cardinality kwargs rather than leaking or dropping the metric.
    filtering_sink = PrometheusMetricsSink(registry=registry)
    await filtering_sink.increment(
        "submitted_total",
        1,
        queue="jobs",
        status="ready",
        error_type="",
        message_id="msg-secret-123",
        dedup_key="dedup-secret-456",
        payload='{"card":"4111"}',
    )
    await filtering_sink.observe(
        "queue_wait_duration",
        0.125,
        queue="jobs",
        message_id="msg-secret-123",
    )
    await filtering_sink.gauge(
        "worker_in_flight",
        2.0,
        queue="jobs",
        payload="secret",
    )

    rendered = generate_latest(registry).decode("utf-8")
    for forbidden in (
        "message_id",
        "dedup_key",
        "payload",
        "msg-secret-123",
        "dedup-secret-456",
        "4111",
    ):
        assert forbidden not in rendered
    assert (
        registry.get_sample_value(
            "taskqx_submitted_total",
            {
                "backend": "",
                "namespace": "",
                "queue": "jobs",
                "status": "ready",
                "error_type": "",
            },
        )
        == 1.0
    )

    strict_sink = PrometheusMetricsSink(
        registry=CollectorRegistry(), strict_labels=True
    )
    with pytest.raises(ValidationError):
        await strict_sink.increment("submitted_total", 1, message_id="m-1")
    with pytest.raises(ValidationError):
        await strict_sink.observe("queue_wait_duration", 0.1, dedup_key="k-1")
    with pytest.raises(ValidationError):
        await strict_sink.gauge("worker_in_flight", 1.0, payload="secret")


@pytest.mark.asyncio
@pytest.mark.redis
async def test_prometheus_sink_works_with_redis_broker_end_to_end() -> None:
    pytest.importorskip("redis.asyncio")
    from redis.asyncio import Redis

    namespace = f"taskqx-prom-{uuid4()}"
    registry = CollectorRegistry()
    sink = PrometheusMetricsSink(registry=registry, backend="redis", namespace=namespace)
    broker = RedisBroker.from_url(namespace=namespace, metrics=sink)
    await broker.start()
    try:
        await broker.submit(queue="jobs", payload={"hello": "prom"})
        delivery = await broker.consumer("jobs").__anext__()
        await delivery.ack()
        await broker.inspect("jobs")
    finally:
        await broker.close()
        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
            if keys:
                await cleanup.delete(*keys)
        finally:
            await cleanup.aclose()

    labels = {
        "backend": "redis",
        "namespace": namespace,
        "queue": "jobs",
        "status": "",
        "error_type": "",
    }
    assert registry.get_sample_value("taskqx_submitted_total", labels) == 1.0
    assert registry.get_sample_value("taskqx_claimed_total", labels) == 1.0
    assert registry.get_sample_value("taskqx_acked_total", labels) == 1.0
    assert registry.get_sample_value("taskqx_queue_wait_duration_count", labels) == 1.0
