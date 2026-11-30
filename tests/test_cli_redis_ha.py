"""CLI Seam tests for Redis Cluster mode and keyspace migration."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from uuid import uuid4

import pytest

from taskqx import RedisBroker
from taskqx.cli import main


def test_cli_rejects_cluster_mode_with_sqlite(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = tmp_path / "cluster-flag.db"
    assert main(["--sqlite", str(db), "--cluster-mode", "health"]) == 2
    assert "--cluster-mode" in capsys.readouterr().err


@pytest.mark.redis
def test_cli_redis_migrate_keyspace_to_cluster_and_operate(
    capsys: pytest.CaptureFixture[str],
) -> None:
    pytest.importorskip("redis.asyncio")
    from redis.asyncio import Redis

    redis_url = "redis://127.0.0.1:6379/2"
    namespace = f"taskqx-cli-cluster-{uuid4()}"

    async def seed() -> tuple[str, str]:
        async with RedisBroker.from_url(redis_url, namespace=namespace) as broker:
            ready = await broker.submit(
                queue="jobs", payload={"secret": "cli-cluster-secret"}
            )
            dlq_sub = await broker.submit(queue="jobs", payload={"fail": "dlq"})
            # Consume first so dlq_sub is next, ack ready, then reject dlq_sub.
            d1 = await broker.consumer("jobs").__anext__()
            assert d1.message.id == ready.message_id
            # Re-submit ready message so inspect works on an active message too.
            await d1.ack()
            d2 = await broker.consumer("jobs").__anext__()
            assert d2.message.id == dlq_sub.message_id
            await d2.reject(reason="broken")
            active = await broker.submit(
                queue="jobs", payload={"secret": "active-secret"}
            )
            return active.message_id, dlq_sub.message_id

    async def plant_conflict(msg_id: str) -> str:
        client = Redis.from_url(redis_url, decode_responses=True)
        try:
            conflict_key = f"{{{namespace}:queue:jobs}}:message:{msg_id}"
            await client.hset(conflict_key, mapping={"queue": "jobs", "status": "acked"})
            return conflict_key
        finally:
            await client.aclose()

    async def clear_key(key: str) -> None:
        client = Redis.from_url(redis_url, decode_responses=True)
        try:
            await client.unlink(key)
        finally:
            await client.aclose()

    async def cleanup() -> None:
        client = Redis.from_url(redis_url, decode_responses=True)
        try:
            for pattern in (f"{namespace}:*", f"{{{namespace}:queue:*}}:*"):
                keys = [key async for key in client.scan_iter(match=pattern)]
                if keys:
                    await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        active_id, dlq_id = asyncio.run(seed())
        capsys.readouterr()

        # 1. --apply without --yes is rejected (exit 2).
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "redis",
                    "migrate-keyspace",
                    "--target-version",
                    "3",
                    "--apply",
                ]
            )
            == 2
        )
        assert "--yes" in capsys.readouterr().err

        # 2. Dry-run previews v3 migration as JSON and touches nothing.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "redis",
                    "migrate-keyspace",
                    "--target-version",
                    "3",
                ]
            )
            == 0
        )
        dry_payload = json.loads(capsys.readouterr().out)
        assert dry_payload["dry_run"] is True
        assert dry_payload["target_version"] == "3"
        assert active_id in dry_payload["migrated"]
        assert dry_payload["conflicts"] == []

        # 3. Conflict aborts apply with exit code 1.
        conflict_key = asyncio.run(plant_conflict(active_id))
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "redis",
                    "migrate-keyspace",
                    "--cluster-mode",
                    "--apply",
                    "--yes",
                ]
            )
            == 1
        )
        conflict_payload = json.loads(capsys.readouterr().out)
        assert conflict_payload["conflicts"]
        asyncio.run(clear_key(conflict_key))

        # 4. Clean apply migrates keyspace to v3.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "redis",
                    "migrate-keyspace",
                    "--cluster-mode",
                    "--apply",
                    "--yes",
                ]
            )
            == 0
        )
        applied_payload = json.loads(capsys.readouterr().out)
        assert applied_payload["dry_run"] is False
        assert applied_payload["target_version"] == "3"
        assert applied_payload["conflicts"] == []

        # 5. Subsequent dry-run is clean/empty.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "redis",
                    "migrate-keyspace",
                    "--target-version",
                    "3",
                ]
            )
            == 0
        )
        after_payload = json.loads(capsys.readouterr().out)
        assert after_payload["migrated"] == []
        assert after_payload["resumed"] == []
        assert after_payload["conflicts"] == []

        # 6. Cluster-mode CLI operations work and redact payloads by default.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "--json",
                    "health",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["healthy"] is True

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

        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "--json",
                    "message",
                    "inspect",
                    active_id,
                ]
            )
            == 0
        )
        inspected_out = capsys.readouterr().out
        assert json.loads(inspected_out)["message"]["payload"] == "<redacted>"
        assert "active-secret" not in inspected_out

        # Cross-queue DLQ replay under --cluster-mode fails cleanly with exit 2.
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--cluster-mode",
                    "dlq",
                    "replay",
                    "jobs",
                    dlq_id,
                    "--target-queue",
                    "other",
                    "--yes",
                ]
            )
            == 2
        )
        err = capsys.readouterr().err
        assert "taskqx: error:" in err and "backend unavailable" not in err
    finally:
        asyncio.run(cleanup())
