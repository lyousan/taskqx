"""Cross-backend BackendScheduler heartbeat & read-only health_check() tests."""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import aiosqlite
import pytest

from taskqx import RedisBroker, SQLiteBroker, ValidationError
from taskqx.scheduler import BackendScheduler
from taskqx.types import utc_now

Broker = SQLiteBroker | RedisBroker


@pytest.fixture(params=("sqlite", pytest.param("redis", marks=pytest.mark.redis)))
async def broker(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[Broker]:
    if request.param == "sqlite":
        async with SQLiteBroker(tmp_path / "conformance-sched-health.db") as instance:
            yield instance
        return

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-conformance-sched-{uuid4()}"
    redis_instance = RedisBroker.from_url(namespace=namespace)
    await redis_instance.start()
    try:
        yield redis_instance
    finally:
        await redis_instance.close()
        from redis.asyncio import Redis

        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
            if keys:
                await cleanup.delete(*keys)
        finally:
            await cleanup.aclose()


@pytest.mark.asyncio
async def test_scheduler_tick_persists_heartbeat_and_health_check_reports_status(
    broker: Broker,
) -> None:
    initial = await broker.health_check()
    initial_checks = {c.name: c for c in initial.checks}
    assert initial.healthy
    assert "scheduler" in initial_checks
    assert initial_checks["scheduler"].status == "ok"

    await broker.submit(
        queue="jobs", payload={"delayed": True}, delay=timedelta(milliseconds=20)
    )
    await asyncio.sleep(0.03)
    scheduler = broker.scheduler(instance_id="sched-alpha")
    processed = await scheduler.tick()
    assert processed == 1

    fresh = await broker.health_check(
        scheduler_stale_after=timedelta(seconds=5),
        scheduler_error_after=timedelta(seconds=10),
    )
    fresh_checks = {c.name: c for c in fresh.checks}
    assert fresh.healthy
    assert fresh_checks["scheduler"].status == "ok"
    detail = fresh_checks["scheduler"].detail or ""
    assert "sched-alpha" in detail
    assert "processed=1" in detail

    # Wait briefly past a very tight stale threshold to observe warning -> error transitions.
    await asyncio.sleep(0.04)
    warn_report = await broker.health_check(
        scheduler_stale_after=timedelta(milliseconds=15),
        scheduler_error_after=timedelta(seconds=10),
    )
    warn_checks = {c.name: c for c in warn_report.checks}
    assert warn_report.healthy
    assert warn_checks["scheduler"].status == "warning"
    assert "sched-alpha" in (warn_checks["scheduler"].detail or "")

    err_report = await broker.health_check(
        scheduler_stale_after=timedelta(milliseconds=10),
        scheduler_error_after=timedelta(milliseconds=20),
    )
    err_checks = {c.name: c for c in err_report.checks}
    assert not err_report.healthy
    assert err_checks["scheduler"].status == "error"
    assert "sched-alpha" in (err_checks["scheduler"].detail or "")


@pytest.mark.asyncio
async def test_sqlite_scheduler_stale_detection_with_clock_and_readonly_probe(
    tmp_path: Path,
) -> None:
    database = tmp_path / "sched-readonly.db"
    now = [utc_now()]
    async with SQLiteBroker(
        database,
        clock=lambda: now[0],
        scheduler_stale_after=timedelta(seconds=10),
        scheduler_error_after=timedelta(seconds=30),
    ) as writer:
        await writer.submit(queue="jobs", payload={"id": 1})
        await writer.scheduler(instance_id="sched-clock").tick()

        now[0] += timedelta(seconds=11)
        warn = await writer.health_check()
        assert warn.healthy
        assert {c.name: c for c in warn.checks}["scheduler"].status == "warning"

        now[0] += timedelta(seconds=25)
        err = await writer.health_check()
        assert not err.healthy
        assert {c.name: c for c in err.checks}["scheduler"].status == "error"

    before = database.read_bytes()
    os.chmod(database, 0o444)
    reader = SQLiteBroker(
        database,
        clock=lambda: now[0],
        scheduler_stale_after=timedelta(seconds=10),
    )
    try:
        readonly_report = await reader.health_check()
        assert {c.name: c for c in readonly_report.checks}["scheduler"].status == "warning"
    finally:
        await reader.close()
        os.chmod(database, 0o644)
    assert database.read_bytes() == before


@pytest.mark.asyncio
async def test_failed_scheduler_tick_does_not_record_heartbeat(tmp_path: Path) -> None:
    class FailingBackend:
        async def _scheduler_queues(self) -> tuple[str, ...]:
            return ("jobs",)

        async def maintain(self, queue: str | None = None) -> int:
            del queue
            raise RuntimeError("boom")

        async def _record_scheduler_heartbeat(self, **_kwargs: object) -> None:
            raise AssertionError("failed tick must not persist heartbeat")

    scheduler = BackendScheduler(FailingBackend(), instance_id="sched-fail")
    with pytest.raises(RuntimeError, match="boom"):
        await scheduler.tick()

    async with SQLiteBroker(tmp_path / "invalid-thresholds.db") as broker:
        with pytest.raises(ValidationError):
            await broker.health_check(scheduler_stale_after=0)
        with pytest.raises(ValidationError):
            await broker.health_check(
                scheduler_stale_after=timedelta(seconds=10),
                scheduler_error_after=timedelta(seconds=5),
            )


@pytest.mark.asyncio
async def test_scheduler_tick_emits_duration_metric_and_handles_corrupt_metadata(
    tmp_path: Path,
) -> None:
    class Recorder:
        def __init__(self) -> None:
            self.increments: list[tuple[str, int]] = []
            self.observations: list[tuple[str, float]] = []

        async def increment(self, name: str, value: int = 1, **_labels: str) -> None:
            self.increments.append((name, value))

        async def observe(self, name: str, value: float, **_labels: str) -> None:
            self.observations.append((name, value))

    metrics = Recorder()
    db_path = tmp_path / "sched-metrics.db"
    async with SQLiteBroker(db_path, metrics=metrics) as broker:
        await broker.submit(queue="jobs", payload={"id": 1})
        assert await broker.scheduler(instance_id="sched-metrics").tick() == 0
        assert ("scheduler_ticks_total", 1) in metrics.increments
        durations = [
            value for name, value in metrics.observations if name == "scheduler_tick_duration"
        ]
        assert len(durations) == 1 and isinstance(durations[0], float) and durations[0] >= 0.0

        async with aiosqlite.connect(db_path) as conn:
            await conn.execute(
                "UPDATE scheduler_heartbeats SET last_tick_at='not-a-float' WHERE id=1"
            )
            await conn.commit()
        corrupt_report = await broker.health_check()
        assert not corrupt_report.healthy
        assert {c.name: c for c in corrupt_report.checks}["scheduler"].status == "error"
