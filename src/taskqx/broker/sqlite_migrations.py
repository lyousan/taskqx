"""Versioned, transactional SQLite schema migrations."""

from __future__ import annotations

from typing import Final

import aiosqlite

from ..errors import ValidationError

CURRENT_SQLITE_SCHEMA_VERSION: Final = 4


async def apply_sqlite_migrations(
    connection: aiosqlite.Connection, *, fail_at_version: int | None = None
) -> None:
    """Apply forward migrations in one transaction; test injection proves rollback."""

    cursor = await connection.cursor()
    await cursor.execute("BEGIN IMMEDIATE")
    try:
        await cursor.execute(
            "CREATE TABLE IF NOT EXISTS taskqx_schema (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        row = await (
            await cursor.execute(
                "SELECT value FROM taskqx_schema WHERE key='version'"
            )
        ).fetchone()
        version = int(row[0]) if row is not None else 1
        if version > CURRENT_SQLITE_SCHEMA_VERSION:
            raise ValidationError(
                f"SQLite schema {version} is newer than supported {CURRENT_SQLITE_SCHEMA_VERSION}"
            )
        while version < CURRENT_SQLITE_SCHEMA_VERSION:
            next_version = version + 1
            if next_version == 2:
                await cursor.execute(
                    "CREATE TABLE IF NOT EXISTS taskqx_schema_migrations (version INTEGER PRIMARY KEY, applied_at REAL NOT NULL)"
                )
            elif next_version == 3:
                table_row = await (
                    await cursor.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name='messages'"
                    )
                ).fetchone()
                if table_row is not None:
                    columns = {
                        col[1]
                        for col in await (
                            await cursor.execute("PRAGMA table_info(messages)")
                        ).fetchall()
                    }
                    if "priority" not in columns:
                        await cursor.execute(
                            "ALTER TABLE messages ADD COLUMN priority INTEGER NOT NULL DEFAULT 0"
                        )
                    await cursor.execute("DROP INDEX IF EXISTS idx_messages_claim")
                    await cursor.execute(
                        "CREATE INDEX idx_messages_claim ON messages(queue, status, priority DESC, created_at, id)"
                    )
            elif next_version == 4:
                table_row = await (
                    await cursor.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name='messages'"
                    )
                ).fetchone()
                if table_row is not None:
                    columns = {
                        col[1]
                        for col in await (
                            await cursor.execute("PRAGMA table_info(messages)")
                        ).fetchall()
                    }
                    if "rate_limit_key" not in columns:
                        await cursor.execute(
                            "ALTER TABLE messages ADD COLUMN rate_limit_key TEXT"
                        )
                await cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS queue_rate_limits (
                        queue TEXT NOT NULL,
                        limit_key TEXT NOT NULL,
                        tokens REAL NOT NULL,
                        updated_at REAL NOT NULL,
                        PRIMARY KEY (queue, limit_key)
                    )
                    """
                )
            if fail_at_version == next_version:
                raise RuntimeError(
                    f"injected SQLite migration failure at version {next_version}"
                )
            await cursor.execute(
                "INSERT OR IGNORE INTO taskqx_schema_migrations(version, applied_at) VALUES (?, unixepoch())",
                (next_version,),
            )
            await cursor.execute(
                "INSERT INTO taskqx_schema(key, value) VALUES ('version', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(next_version),),
            )
            version = next_version
        await cursor.execute("COMMIT")
    except Exception:
        await cursor.execute("ROLLBACK")
        raise
