"""CLI Seam tests for queue, dlq, eq, and scheduler non-interactive subcommands."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from taskqx import FinishOutcome, RedisBroker, SQLiteBroker
from taskqx.cli import main
from taskqx.types import utc_now


def test_cli_queue_list_delete_and_cleanup_guards_and_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "cli-queue-ops.db"

    async def seed() -> None:
        past = utc_now() - timedelta(hours=2)
        async with SQLiteBroker(database, clock=lambda: past) as old_broker:
            await old_broker.submit(queue="beta", payload={"secret": "beta-secret"})
            delivery = await old_broker.consumer("beta").__anext__()
            assert await delivery.ack() is FinishOutcome.ACKED

        async with SQLiteBroker(database) as broker:
            await broker.submit(queue="alpha", payload={"secret": "alpha-secret"})
            await broker.submit(queue="gamma", payload={"secret": "gamma-secret"})

    asyncio.run(seed())
    capsys.readouterr()

    # 1. queue list is read-only and paginates via --limit / --cursor.
    assert main(["--sqlite", str(database), "--json", "queue", "list", "--limit", "2"]) == 0
    page1 = json.loads(capsys.readouterr().out)
    assert page1["backend"] == "sqlite"
    assert page1["total"] == 3
    assert [item["queue"] for item in page1["queues"]] == ["alpha", "beta"]
    assert page1["next_cursor"] is not None

    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "queue",
                "list",
                "--limit",
                "2",
                "--cursor",
                page1["next_cursor"],
            ]
        )
        == 0
    )
    page2 = json.loads(capsys.readouterr().out)
    assert [item["queue"] for item in page2["queues"]] == ["gamma"]
    assert page2["next_cursor"] is None

    # 2. queue cleanup requires --yes.
    assert main(["--sqlite", str(database), "queue", "cleanup", "beta"]) == 2
    assert "--yes" in capsys.readouterr().err

    assert (
        main(
            ["--sqlite", str(database), "--json", "queue", "cleanup", "beta", "--yes"]
        )
        == 0
    )
    cleanup_out = json.loads(capsys.readouterr().out)
    assert cleanup_out["queue"] == "beta"
    assert cleanup_out["cleaned"] == 1

    # 3. queue delete requires --yes and deletes remaining queue records.
    assert main(["--sqlite", str(database), "queue", "delete", "alpha"]) == 2
    assert "--yes" in capsys.readouterr().err

    assert (
        main(["--sqlite", str(database), "--json", "queue", "delete", "alpha", "--yes"])
        == 0
    )
    delete_out = json.loads(capsys.readouterr().out)
    assert delete_out["queue"] == "alpha"
    assert delete_out["deleted"] == 1

    assert main(["--sqlite", str(database), "--json", "queue", "list"]) == 0
    after_list = json.loads(capsys.readouterr().out)
    assert [item["queue"] for item in after_list["queues"]] == ["gamma"]


@pytest.mark.redis
def test_cli_redis_queue_list_delete_and_cleanup(
    capsys: pytest.CaptureFixture[str],
) -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cli-queue-{uuid4()}"
    redis_url = "redis://127.0.0.1:6379/2"

    async def seed() -> None:
        async with RedisBroker.from_url(redis_url, namespace=namespace) as broker:
            await broker.submit(queue="alpha", payload={"a": 1})
            await broker.submit(queue="beta", payload={"b": 2})

    async def cleanup_ns() -> None:
        client = redis_async.Redis.from_url(redis_url, decode_responses=True)
        try:
            keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
            if keys:
                await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        asyncio.run(seed())
        capsys.readouterr()
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "list",
                ]
            )
            == 0
        )
        listed = json.loads(capsys.readouterr().out)
        assert listed["backend"] == "redis"
        assert [item["queue"] for item in listed["queues"]] == ["alpha", "beta"]

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "cleanup",
                    "--yes",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["cleaned"] == 0

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "delete",
                    "alpha",
                    "--yes",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["deleted"] == 1
    finally:
        asyncio.run(cleanup_ns())


def test_cli_dlq_delete_and_replay_batch_sqlite(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "cli-dlq-ops.db"

    async def seed() -> tuple[str, str, str]:
        async with SQLiteBroker(database) as broker:
            s1 = await broker.submit(
                queue="jobs", payload={"secret": "dlq-1"}, workflow_id="wf-1"
            )
            await (await broker.consumer("jobs").__anext__()).reject(
                reason="r1", error=ValueError("v1")
            )
            s2 = await broker.submit(
                queue="jobs", payload={"secret": "dlq-2"}, workflow_id="wf-1"
            )
            await (await broker.consumer("jobs").__anext__()).reject(
                reason="r2", error=ValueError("v2")
            )
            s3 = await broker.submit(
                queue="jobs", payload={"secret": "dlq-3"}, workflow_id="wf-2"
            )
            await (await broker.consumer("jobs").__anext__()).reject(
                reason="r3", error=RuntimeError("r3")
            )
            return s1.message_id, s2.message_id, s3.message_id

    m1, m2, m3 = asyncio.run(seed())
    capsys.readouterr()

    # 1. dlq list redacts payloads by default.
    assert main(["--sqlite", str(database), "--json", "dlq", "list", "jobs"]) == 0
    list_out = capsys.readouterr().out
    assert "dlq-1" not in list_out
    assert "<redacted>" in list_out

    # 2. dlq delete requires --yes and leaves consistency clean.
    assert main(["--sqlite", str(database), "dlq", "delete", "jobs", m3]) == 2
    assert "--yes" in capsys.readouterr().err
    assert (
        main(["--sqlite", str(database), "--json", "dlq", "delete", "jobs", m3, "--yes"])
        == 0
    )
    del_out = json.loads(capsys.readouterr().out)
    assert del_out["deleted"] is True
    assert del_out["message_id"] == m3
    assert main(["--sqlite", str(database), "--json", "queue", "check-consistency", "jobs"]) == 0
    assert json.loads(capsys.readouterr().out)["issues"] == []

    # 3. dlq replay-batch previews read-only by default, requires --apply --yes to mutate.
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "dlq",
                "replay-batch",
                "jobs",
                "--error-type",
                "ValueError",
                "--workflow-id",
                "wf-1",
                "--limit",
                "1",
            ]
        )
        == 0
    )
    preview = json.loads(capsys.readouterr().out)
    assert preview["dry_run"] is True
    assert preview["matched"] == 1
    assert preview["processed"] == 0

    assert (
        main(
            [
                "--sqlite",
                str(database),
                "dlq",
                "replay-batch",
                "jobs",
                "--error-type",
                "ValueError",
                "--apply",
            ]
        )
        == 2
    )
    assert "--yes" in capsys.readouterr().err

    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "dlq",
                "replay-batch",
                "jobs",
                "--error-type",
                "ValueError",
                "--workflow-id",
                "wf-1",
                "--target-queue",
                "repairs",
                "--dedup-mode",
                "remove",
                "--apply",
                "--yes",
            ]
        )
        == 0
    )
    applied = json.loads(capsys.readouterr().out)
    assert applied["dry_run"] is False
    assert applied["matched"] == 2
    assert applied["processed"] == 2
    assert applied["skipped"] == 0
    assert set(applied["message_ids"]) == {m1, m2}
    assert main(["--sqlite", str(database), "--json", "queue", "check-consistency", "jobs"]) == 0
    assert json.loads(capsys.readouterr().out)["issues"] == []
    assert main(["--sqlite", str(database), "--json", "queue", "check-consistency", "repairs"]) == 0
    assert json.loads(capsys.readouterr().out)["issues"] == []


@pytest.mark.redis
def test_cli_redis_dlq_delete_and_replay_batch(
    capsys: pytest.CaptureFixture[str],
) -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cli-dlq-{uuid4()}"
    redis_url = "redis://127.0.0.1:6379/2"

    async def seed() -> tuple[str, str]:
        async with RedisBroker.from_url(redis_url, namespace=namespace) as broker:
            s1 = await broker.submit(
                queue="jobs", payload={"secret": "r-dlq-1"}, workflow_id="wf-1"
            )
            await (await broker.consumer("jobs").__anext__()).reject(
                reason="r1", error=ValueError("v1")
            )
            s2 = await broker.submit(
                queue="jobs", payload={"secret": "r-dlq-2"}, workflow_id="wf-2"
            )
            await (await broker.consumer("jobs").__anext__()).reject(
                reason="r2", error=RuntimeError("r2")
            )
            return s1.message_id, s2.message_id

    async def cleanup_ns() -> None:
        client = redis_async.Redis.from_url(redis_url, decode_responses=True)
        try:
            keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
            if keys:
                await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        m1, m2 = asyncio.run(seed())
        capsys.readouterr()

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "dlq",
                    "delete",
                    "jobs",
                    m2,
                    "--yes",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["deleted"] is True
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "check-consistency",
                    "jobs",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["issues"] == []

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "dlq",
                    "replay-batch",
                    "jobs",
                    "--error-type",
                    "ValueError",
                    "--apply",
                    "--yes",
                ]
            )
            == 0
        )
        replayed = json.loads(capsys.readouterr().out)
        assert replayed["matched"] == 1
        assert replayed["processed"] == 1
        assert replayed["message_ids"] == [m1]
    finally:
        asyncio.run(cleanup_ns())


def test_cli_eq_list_replay_and_delete_sqlite(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "cli-eq-ops.db"

    async def seed() -> tuple[str, str]:
        async with SQLiteBroker(database) as broker:
            past = utc_now() - timedelta(seconds=5)
            e1 = await broker.submit(
                queue="jobs",
                payload={"secret": "eq-secret-1"},
                expires_at=past,
                workflow_id="wf-eq",
            )
            e2 = await broker.submit(
                queue="jobs",
                payload={"secret": "eq-secret-2"},
                expires_at=past,
                workflow_id="wf-eq",
            )
            return e1.message_id, e2.message_id

    e1, e2 = asyncio.run(seed())
    capsys.readouterr()

    # 1. eq list redacts payload by default, reveals with --include-payload.
    assert main(["--sqlite", str(database), "--json", "eq", "list", "jobs"]) == 0
    redacted_out = capsys.readouterr().out
    assert "eq-secret-1" not in redacted_out
    listed = json.loads(redacted_out)
    assert len(listed["expired"]) == 2
    assert listed["expired"][0]["message"]["payload"] == "<redacted>"

    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "--include-payload",
                "eq",
                "list",
                "jobs",
                "--limit",
                "1",
            ]
        )
        == 0
    )
    revealed = json.loads(capsys.readouterr().out)
    assert revealed["total"] == 2
    assert revealed["next_cursor"] is not None
    assert revealed["expired"][0]["message"]["payload"]["secret"].startswith("eq-secret-")

    # 2. eq replay requires --yes and moves/requeues expired message.
    assert main(["--sqlite", str(database), "eq", "replay", "jobs", e1]) == 2
    assert "--yes" in capsys.readouterr().err

    future = (utc_now() + timedelta(hours=1)).isoformat()
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "eq",
                "replay",
                "jobs",
                e1,
                "--target-queue",
                "repairs",
                "--expires-at",
                future,
                "--dedup-mode",
                "remove",
                "--yes",
            ]
        )
        == 0
    )
    rep_out = json.loads(capsys.readouterr().out)
    assert rep_out["replayed"] == e1
    assert rep_out["queue"] == "repairs"

    # 3. eq delete requires --yes and keeps consistency clean.
    assert main(["--sqlite", str(database), "eq", "delete", "jobs", e2]) == 2
    assert "--yes" in capsys.readouterr().err

    assert (
        main(["--sqlite", str(database), "--json", "eq", "delete", "jobs", e2, "--yes"])
        == 0
    )
    del_out = json.loads(capsys.readouterr().out)
    assert del_out["deleted"] is True
    assert del_out["message_id"] == e2
    assert main(["--sqlite", str(database), "--json", "queue", "check-consistency", "jobs"]) == 0
    assert json.loads(capsys.readouterr().out)["issues"] == []


@pytest.mark.redis
def test_cli_redis_eq_list_replay_and_delete(
    capsys: pytest.CaptureFixture[str],
) -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cli-eq-{uuid4()}"
    redis_url = "redis://127.0.0.1:6379/2"

    async def seed() -> tuple[str, str]:
        async with RedisBroker.from_url(redis_url, namespace=namespace) as broker:
            now = await broker._now()
            e1 = await broker.submit(
                queue="jobs", payload={"secret": "redis-eq-1"}, expires_at=now - timedelta(seconds=1)
            )
            e2 = await broker.submit(
                queue="jobs", payload={"secret": "redis-eq-2"}, expires_at=now - timedelta(seconds=1)
            )
            return e1.message_id, e2.message_id

    async def cleanup_ns() -> None:
        client = redis_async.Redis.from_url(redis_url, decode_responses=True)
        try:
            keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
            if keys:
                await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        e1, e2 = asyncio.run(seed())
        capsys.readouterr()

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "eq",
                    "list",
                    "jobs",
                ]
            )
            == 0
        )
        raw_out = capsys.readouterr().out
        assert "redis-eq-" not in raw_out
        assert len(json.loads(raw_out)["expired"]) == 2

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "eq",
                    "replay",
                    "jobs",
                    e1,
                    "--yes",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["replayed"] == e1

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "eq",
                    "delete",
                    "jobs",
                    e2,
                    "--yes",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["deleted"] is True
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "check-consistency",
                    "jobs",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["issues"] == []
    finally:
        asyncio.run(cleanup_ns())


def test_cli_scheduler_run_once_and_max_ticks_sqlite(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "cli-scheduler.db"

    async def seed() -> str:
        async with SQLiteBroker(database) as broker:
            sub = await broker.submit(
                queue="jobs",
                payload={"secret": "delayed-secret"},
                delay=timedelta(milliseconds=10),
            )
            return sub.message_id

    message_id = asyncio.run(seed())
    capsys.readouterr()

    # Invalid interval/max-ticks rejected with exit code 2.
    assert main(["--sqlite", str(database), "scheduler", "run", "--interval", "0"]) == 2
    assert "interval" in capsys.readouterr().err
    assert main(["--sqlite", str(database), "scheduler", "run", "--max-ticks", "0"]) == 2
    assert "max-ticks" in capsys.readouterr().err

    # Wait briefly so the delayed message becomes due, then advance via scheduler run --once.
    asyncio.run(asyncio.sleep(0.03))
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "scheduler",
                "run",
                "--queue",
                "jobs",
                "--once",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "delayed-secret" not in out
    data = json.loads(out)
    assert data["backend"] == "sqlite"
    assert data["queues"] == ["jobs"]
    assert data["ticks"] == 1
    assert data["processed"] == 1

    async def verify_ready() -> None:
        async with SQLiteBroker(database) as broker:
            delivery = await broker.consumer("jobs").__anext__()
            assert delivery.message.id == message_id
            await delivery.ack()

    asyncio.run(verify_ready())


@pytest.mark.redis
def test_cli_redis_scheduler_run_and_cluster_mode_ops(
    capsys: pytest.CaptureFixture[str],
) -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cli-sched-{uuid4()}"
    redis_url = "redis://127.0.0.1:6379/2"

    async def seed() -> tuple[str, str]:
        async with RedisBroker.from_url(
            redis_url, namespace=namespace, cluster_mode=True
        ) as broker:
            delayed = await broker.submit(
                queue="jobs",
                payload={"secret": "sched-secret"},
                delay=timedelta(milliseconds=15),
            )
            dlq = await broker.submit(queue="jobs", payload={"secret": "dlq-secret"})
            delivery = await broker.consumer("jobs").__anext__()
            assert delivery.message.id == dlq.message_id
            await delivery.reject(reason="broken", error=ValueError("v"))
            return delayed.message_id, dlq.message_id

    async def cleanup_ns() -> None:
        client = redis_async.Redis.from_url(redis_url, decode_responses=True)
        try:
            for pattern in (f"{namespace}:*", f"{{{namespace}:queue:*}}:*"):
                keys = [key async for key in client.scan_iter(match=pattern)]
                if keys:
                    await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        delayed_id, dlq_id = asyncio.run(seed())
        asyncio.run(asyncio.sleep(0.03))
        capsys.readouterr()

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "--json",
                    "scheduler",
                    "run",
                    "--queue",
                    "jobs",
                    "--max-ticks",
                    "2",
                    "--interval",
                    "0.01",
                ]
            )
            == 0
        )
        sched_data = json.loads(capsys.readouterr().out)
        assert sched_data["backend"] == "redis"
        assert sched_data["ticks"] == 2
        assert sched_data["processed"] >= 1

        # Cross-queue batch replay under --cluster-mode fails cleanly with exit 2.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "dlq",
                    "replay-batch",
                    "jobs",
                    "--target-queue",
                    "other",
                ]
            )
            == 2
        )
        assert "taskqx: error:" in capsys.readouterr().err

        # Same-queue delete under --cluster-mode leaves consistency clean.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "--json",
                    "dlq",
                    "delete",
                    "jobs",
                    dlq_id,
                    "--yes",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["deleted"] is True
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "--json",
                    "queue",
                    "check-consistency",
                    "jobs",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["issues"] == []
        assert delayed_id
    finally:
        asyncio.run(cleanup_ns())


def test_cli_scheduler_run_handles_sigterm_and_eq_dlq_purge_guards(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import subprocess
    import sys
    import time

    database = tmp_path / "cli-sched-sig.db"

    async def seed() -> None:
        async with SQLiteBroker(database) as broker:
            await broker.submit(
                queue="jobs",
                payload={"secret": "sig-secret"},
                delay=timedelta(milliseconds=10),
            )
            past = utc_now() - timedelta(seconds=5)
            await broker.submit(
                queue="jobs", payload={"secret": "exp-purge"}, expires_at=past
            )
            d_sub = await broker.submit(queue="jobs", payload={"secret": "dlq-purge"})
            d = await broker.consumer("jobs").__anext__()
            assert d.message.id == d_sub.message_id
            await d.reject(reason="bad", error=ValueError("v"))

    asyncio.run(seed())
    capsys.readouterr()

    # Check eq replay-batch / eq purge / dlq purge dry-run & --apply --yes guards.
    assert main(["--sqlite", str(database), "eq", "purge", "jobs", "--apply"]) == 2
    assert "--yes" in capsys.readouterr().err
    assert main(["--sqlite", str(database), "dlq", "purge", "jobs", "--apply"]) == 2
    assert "--yes" in capsys.readouterr().err

    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "eq",
                "replay-batch",
                "jobs",
                "--apply",
                "--yes",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["processed"] == 1

    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "dlq",
                "purge",
                "jobs",
                "--apply",
                "--yes",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["processed"] == 1

    # Continuous scheduler run advances delayed message and exits cleanly on SIGTERM.
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "taskqx",
            "--sqlite",
            str(database),
            "--json",
            "scheduler",
            "run",
            "--queues",
            "jobs",
            "--interval",
            "0.01",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        import sqlite3 as _sqlite3

        deadline = time.monotonic() + 5.0
        heartbeat_seen = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            with _sqlite3.connect(database) as conn:
                row = conn.execute("SELECT COUNT(*) FROM scheduler_heartbeats").fetchone()
            if row is not None and int(row[0]) > 0:
                heartbeat_seen = True
                break
            time.sleep(0.02)
        assert heartbeat_seen, "scheduler subprocess did not emit heartbeat before SIGTERM"
        proc.terminate()
        stdout, stderr = proc.communicate(timeout=5)
    except Exception:
        proc.kill()
        raise
    assert proc.returncode == 0, stderr
    assert "sig-secret" not in stdout
    stopped = json.loads(stdout)
    assert stopped["status"] == "stopped"
    assert stopped["queues"] == ["jobs"]


def test_cli_queue_pause_and_resume_guards_and_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "cli-pause.db"

    async def seed() -> None:
        async with SQLiteBroker(database) as broker:
            await broker.submit(queue="jobs", payload={"secret": "pause-secret"})

    asyncio.run(seed())
    capsys.readouterr()

    assert main(["--sqlite", str(database), "queue", "pause", "jobs"]) == 2
    assert "--yes" in capsys.readouterr().err
    assert main(["--sqlite", str(database), "queue", "resume", "jobs"]) == 2
    assert "--yes" in capsys.readouterr().err

    assert (
        main(["--sqlite", str(database), "--json", "queue", "pause", "jobs", "--yes"])
        == 0
    )
    paused_out = json.loads(capsys.readouterr().out)
    assert paused_out == {
        "backend": "sqlite",
        "namespace": None,
        "queue": "jobs",
        "paused": True,
    }

    assert main(["--sqlite", str(database), "--json", "queue", "inspect", "jobs"]) == 0
    assert json.loads(capsys.readouterr().out)["stats"]["paused"] is True

    assert main(["--sqlite", str(database), "--json", "queue", "list"]) == 0
    assert json.loads(capsys.readouterr().out)["queues"][0]["paused"] is True

    assert (
        main(["--sqlite", str(database), "--json", "queue", "resume", "jobs", "--yes"])
        == 0
    )
    resumed_out = json.loads(capsys.readouterr().out)
    assert resumed_out == {
        "backend": "sqlite",
        "namespace": None,
        "queue": "jobs",
        "paused": False,
    }

    assert main(["--sqlite", str(database), "--json", "queue", "inspect", "jobs"]) == 0
    assert json.loads(capsys.readouterr().out)["stats"]["paused"] is False


@pytest.mark.redis
def test_cli_redis_queue_pause_and_resume(capsys: pytest.CaptureFixture[str]) -> None:
    redis_async = pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cli-pause-{uuid4()}"
    redis_url = "redis://127.0.0.1:6379/2"

    async def seed() -> None:
        async with RedisBroker.from_url(redis_url, namespace=namespace) as broker:
            await broker.submit(queue="jobs", payload={"token": "secret"})

    async def cleanup_ns() -> None:
        client = redis_async.Redis.from_url(redis_url, decode_responses=True)
        try:
            keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
            if keys:
                await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        asyncio.run(seed())
        capsys.readouterr()

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "queue",
                    "pause",
                    "jobs",
                ]
            )
            == 2
        )
        assert "--yes" in capsys.readouterr().err

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "pause",
                    "jobs",
                    "--yes",
                ]
            )
            == 0
        )
        paused_out = json.loads(capsys.readouterr().out)
        assert paused_out == {
            "backend": "redis",
            "namespace": namespace,
            "queue": "jobs",
            "paused": True,
        }

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "inspect",
                    "jobs",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["stats"]["paused"] is True

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "queue",
                    "resume",
                    "jobs",
                    "--yes",
                ]
            )
            == 0
        )
        resumed_out = json.loads(capsys.readouterr().out)
        assert resumed_out == {
            "backend": "redis",
            "namespace": namespace,
            "queue": "jobs",
            "paused": False,
        }
    finally:
        asyncio.run(cleanup_ns())
