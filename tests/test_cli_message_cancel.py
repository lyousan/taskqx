"""CLI Seam tests for `taskqx message cancel` across SQLite and Redis."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from taskqx import ConsumerOptions, RedisBroker, SQLiteBroker
from taskqx.cli import main


def test_cli_message_cancel_requires_yes_redacts_payload_and_outputs_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "cli-cancel.db"

    async def seed_states() -> tuple[str, str]:
        async with SQLiteBroker(database) as broker:
            leased = await broker.submit(
                queue="jobs", payload={"secret": "in-flight"}
            )
            consumer = broker.consumer(
                "jobs", options=ConsumerOptions(lease_seconds=60)
            )
            delivery = await consumer.__anext__()
            assert delivery.message.id == leased.message_id
            await consumer.close()
            delayed = await broker.submit(
                queue="jobs",
                payload={"secret": "delayed-secret"},
                delay=timedelta(seconds=30),
            )
            return delayed.message_id, leased.message_id

    delayed_id, leased_id = asyncio.run(seed_states())
    capsys.readouterr()

    # 1. Missing --yes is rejected with exit code 2 and leaves state untouched.
    assert main(["--sqlite", str(database), "message", "cancel", delayed_id]) == 2
    err = capsys.readouterr().err
    assert "--yes" in err

    # 2. Confirmed cancel outputs JSON with redacted payload by default.
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "message",
                "cancel",
                delayed_id,
                "--reason",
                "operator-abort",
                "--yes",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["backend"] == "sqlite"
    assert data["message_id"] == delayed_id
    assert data["cancelled"] is True
    assert data["status"] == "cancelled"
    assert data["reason"] == "operator-abort"
    assert data["message"]["payload"] == "<redacted>"
    assert "delayed-secret" not in out

    # 3. --include-payload reveals payload when explicitly requested.
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "--include-payload",
                "message",
                "cancel",
                leased_id,
                "--yes",
            ]
        )
        == 0
    )
    leased_data = json.loads(capsys.readouterr().out)
    assert leased_data["cancelled"] is False
    assert leased_data["status"] == "leased"
    assert leased_data["message"]["payload"] == {"secret": "in-flight"}

    # 4. Missing message ID returns deterministic JSON.
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "message",
                "cancel",
                "no-such-id",
                "--yes",
            ]
        )
        == 0
    )
    missing_data = json.loads(capsys.readouterr().out)
    assert missing_data["cancelled"] is False
    assert missing_data["status"] is None


@pytest.mark.redis
def test_cli_message_cancel_redis_url_roundtrip(
    capsys: pytest.CaptureFixture[str],
) -> None:
    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-cli-cancel-{uuid4()}"
    redis_url = "redis://127.0.0.1:6379/2"

    async def seed() -> str:
        async with RedisBroker.from_url(redis_url, namespace=namespace) as broker:
            sub = await broker.submit(
                queue="jobs", payload={"token": "sensitive-redis"}
            )
            return sub.message_id

    async def cleanup() -> None:
        from redis.asyncio import Redis

        client = Redis.from_url(redis_url, decode_responses=True)
        try:
            keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
            if keys:
                await client.unlink(*keys)
        finally:
            await client.aclose()

    try:
        message_id = asyncio.run(seed())
        capsys.readouterr()
        assert (
            main(
                [
                    "--redis-url",
                    redis_url,
                    "--namespace",
                    namespace,
                    "--json",
                    "message",
                    "cancel",
                    message_id,
                    "--reason",
                    "cli-redis",
                    "--yes",
                ]
            )
            == 0
        )
        out = capsys.readouterr().out
        payload = json.loads(out)
        assert payload["backend"] == "redis"
        assert payload["namespace"] == namespace
        assert payload["cancelled"] is True
        assert payload["status"] == "cancelled"
        assert payload["reason"] == "cli-redis"
        assert payload["message"]["payload"] == "<redacted>"
        assert "sensitive-redis" not in out
    finally:
        asyncio.run(cleanup())


def test_cli_message_cancel_succeeds_even_with_unavailable_serializer(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from tests.support import BinaryJsonSerializer

    database = tmp_path / "cli-cancel-bin.db"

    async def seed() -> str:
        async with SQLiteBroker(database, serializer=BinaryJsonSerializer()) as broker:
            sub = await broker.submit(queue="jobs", payload={"secret": "bin"})
            return sub.message_id

    message_id = asyncio.run(seed())
    capsys.readouterr()
    assert (
        main(
            [
                "--sqlite",
                str(database),
                "--json",
                "message",
                "cancel",
                message_id,
                "--yes",
            ]
        )
        == 0
    )
    data = json.loads(capsys.readouterr().out)
    assert data["cancelled"] is True
    assert data["status"] == "cancelled"
    assert "message" not in data
