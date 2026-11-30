"""SQLite-specific implementation of the public DLQ/EQ administration API."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import aiosqlite

from ..admin import (
    resolve_replay_dedup_mode,
    validate_batch_filters,
    validate_replay_dedup_options,
)
from ..errors import SerializerUnavailableError, ValidationError
from ..pagination import decode_cursor, encode_cursor, validate_page_limit
from ..payloads import PAYLOAD_UNSET
from ..types import (
    AdminBatchResult,
    DeadLetter,
    ExpiredMessage,
    MessageStatus,
    Page,
    TaskMessage,
    utc_now,
)
from ._time import datetime_from_timestamp as _datetime
from ._time import timestamp as _timestamp

if TYPE_CHECKING:
    from .sqlite import SQLiteBroker


class SQLiteAdmin:
    """DLQ 与 EQ 的显式、可审计管理接口。"""

    def __init__(self, broker: SQLiteBroker) -> None:
        self._broker = broker

    async def list_dead_letters(self, queue: str) -> list[DeadLetter]:
        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            rows = await (
                await self._broker._connection.execute(
                    "SELECT d.*, m.envelope, m.serializer_name, m.serializer_version "
                    "FROM dead_letters d JOIN messages m ON m.id=d.message_id "
                    "WHERE d.queue=? ORDER BY d.failed_at",
                    (queue,),
                )
            ).fetchall()
        return [
            DeadLetter(
                self._broker._decode_message(
                    row["envelope"], row["serializer_name"], row["serializer_version"]
                ),
                row["attempt"],
                row["reason"],
                row["source"],
                _datetime(row["failed_at"]) or utc_now(),
                row["error_type"],
                row["traceback"],
            )
            for row in rows
        ]

    async def list_expired(self, queue: str) -> list[ExpiredMessage]:
        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            rows = await (
                await self._broker._connection.execute(
                    "SELECT e.*, m.envelope, m.serializer_name, m.serializer_version "
                    "FROM expired_messages e JOIN messages m ON m.id=e.message_id "
                    "WHERE e.queue=? ORDER BY e.expired_at",
                    (queue,),
                )
            ).fetchall()
        return [
            ExpiredMessage(
                self._broker._decode_message(
                    row["envelope"], row["serializer_name"], row["serializer_version"]
                ),
                MessageStatus(row["status_at_expiry"]),
                _datetime(row["expired_at"]) or utc_now(),
                row["attempt"],
            )
            for row in rows
        ]

    async def page_dead_letters(
        self, queue: str, *, cursor: str | None = None, limit: int = 100
    ) -> Page[DeadLetter]:
        """Read a bounded, newest-first DLQ page."""

        rows, next_cursor, total = await self._page_rows(
            queue,
            cursor=cursor,
            limit=limit,
            table="dead_letters",
            timestamp="failed_at",
        )
        items = tuple(
            DeadLetter(
                self._broker._decode_message(
                    row["envelope"], row["serializer_name"], row["serializer_version"]
                ),
                row["attempt"],
                row["reason"],
                row["source"],
                _datetime(row["failed_at"]) or utc_now(),
                row["error_type"],
                row["traceback"],
            )
            for row in rows
        )
        return Page(items, next_cursor, total)

    async def page_expired(
        self, queue: str, *, cursor: str | None = None, limit: int = 100
    ) -> Page[ExpiredMessage]:
        """Read a bounded, newest-first expired-message page."""

        rows, next_cursor, total = await self._page_rows(
            queue,
            cursor=cursor,
            limit=limit,
            table="expired_messages",
            timestamp="expired_at",
        )
        items = tuple(
            ExpiredMessage(
                self._broker._decode_message(
                    row["envelope"], row["serializer_name"], row["serializer_version"]
                ),
                MessageStatus(row["status_at_expiry"]),
                _datetime(row["expired_at"]) or utc_now(),
                row["attempt"],
            )
            for row in rows
        )
        return Page(items, next_cursor, total)

    async def _page_rows(
        self, queue: str, *, cursor: str | None, limit: int, table: str, timestamp: str
    ) -> tuple[list[aiosqlite.Row], str | None, int]:
        limit = validate_page_limit(limit)
        cursor_values = decode_cursor(cursor, size=2)
        parameters: list[Any] = [queue]
        cursor_sql = ""
        if cursor_values is not None:
            record_time, message_id = cursor_values
            if (
                isinstance(record_time, bool)
                or not isinstance(record_time, (int, float))
                or not isinstance(message_id, str)
            ):
                raise ValidationError("cursor 不属于管理列表")
            cursor_sql = (
                f" AND ({timestamp} < ? OR ({timestamp} = ? AND message_id < ?))"
            )
            parameters.extend((record_time, record_time, message_id))
        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            rows = list(
                await (
                    await self._broker._connection.execute(
                        f"SELECT r.*, m.envelope, m.serializer_name, m.serializer_version "
                        f"FROM {table} r JOIN messages m ON m.id=r.message_id "
                        f"WHERE r.queue=?{cursor_sql} "
                        f"ORDER BY r.{timestamp} DESC, r.message_id DESC LIMIT ?",
                        (*parameters, limit + 1),
                    )
                ).fetchall()
            )
            total_row = await (
                await self._broker._connection.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE queue=?", (queue,)
                )
            ).fetchone()
            assert total_row is not None
        next_cursor = (
            encode_cursor(rows[limit - 1][timestamp], rows[limit - 1]["message_id"])
            if len(rows) > limit
            else None
        )
        return rows[:limit], next_cursor, int(total_row[0])

    async def delete_dead_letter(self, queue: str, message_id: str) -> bool:
        """Atomically delete one DLQ audit row and its dead-lettered message record."""
        return await self._delete_audit_entry(
            queue,
            message_id,
            table="dead_letters",
            expected_status=MessageStatus.DEAD_LETTERED,
        )

    async def delete_expired(self, queue: str, message_id: str) -> bool:
        """Atomically delete one EQ audit row and its expired message record."""
        return await self._delete_audit_entry(
            queue,
            message_id,
            table="expired_messages",
            expected_status=MessageStatus.EXPIRED,
        )

    async def _delete_audit_entry(
        self,
        queue: str,
        message_id: str,
        *,
        table: str,
        expected_status: MessageStatus,
    ) -> bool:
        self._broker._validate_queue(queue)
        if not isinstance(message_id, str):
            raise ValidationError("message_id 必须是字符串")
        if not message_id:
            return False
        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            cursor = await self._broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                await cursor.execute(
                    f"DELETE FROM {table} WHERE queue=? AND message_id=?",
                    (queue, message_id),
                )
                deleted = cursor.rowcount > 0
                if deleted:
                    await cursor.execute(
                        "DELETE FROM messages WHERE id=? AND queue=? AND status=?",
                        (message_id, queue, expected_status.value),
                    )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        return deleted

    async def purge_dead_letters(
        self,
        queue: str,
        *,
        error_type: str | None = None,
        workflow_id: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 100,
        dry_run: bool = True,
    ) -> AdminBatchResult:
        """Preview or permanently purge bounded matching DLQ records."""
        return await self._purge_audit(
            queue,
            table="dead_letters",
            time_col="failed_at",
            expected_status=MessageStatus.DEAD_LETTERED,
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
        )

    async def purge_expired(
        self,
        queue: str,
        *,
        error_type: str | None = None,
        workflow_id: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 100,
        dry_run: bool = True,
    ) -> AdminBatchResult:
        """Preview or permanently purge bounded matching EQ records."""
        return await self._purge_audit(
            queue,
            table="expired_messages",
            time_col="expired_at",
            expected_status=MessageStatus.EXPIRED,
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
        )

    async def _select_batch_ids(
        self,
        cursor: aiosqlite.Cursor,
        queue: str,
        *,
        table: str,
        time_col: str,
        expected_status: MessageStatus,
        error_type: str | None,
        workflow_id: str | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
    ) -> list[str]:
        if error_type is not None and table != "dead_letters":
            return []
        clauses = ["r.queue=?", "m.status=?"]
        params: list[Any] = [queue, expected_status.value]
        if error_type is not None:
            clauses.append("r.error_type=?")
            params.append(error_type)
        if workflow_id is not None:
            clauses.append("m.workflow_id=?")
            params.append(workflow_id)
        if since is not None:
            clauses.append(f"r.{time_col}>=?")
            params.append(_timestamp(since))
        if until is not None:
            clauses.append(f"r.{time_col}<=?")
            params.append(_timestamp(until))
        sql = (
            f"SELECT r.message_id FROM {table} r JOIN messages m ON m.id=r.message_id "
            f"WHERE {' AND '.join(clauses)} ORDER BY r.{time_col} ASC, r.message_id ASC LIMIT ?"
        )
        rows = await (await cursor.execute(sql, (*params, limit))).fetchall()
        return [str(row["message_id"]) for row in rows]

    async def _purge_audit(
        self,
        queue: str,
        *,
        table: str,
        time_col: str,
        expected_status: MessageStatus,
        error_type: str | None,
        workflow_id: str | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
        dry_run: bool,
    ) -> AdminBatchResult:
        self._broker._validate_queue(queue)
        limit = validate_batch_filters(
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
        )
        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            cursor = await self._broker._connection.cursor()
            if dry_run:
                matched = await self._select_batch_ids(
                    cursor,
                    queue,
                    table=table,
                    time_col=time_col,
                    expected_status=expected_status,
                    error_type=error_type,
                    workflow_id=workflow_id,
                    since=since,
                    until=until,
                    limit=limit,
                )
                return AdminBatchResult(
                    queue=queue,
                    dry_run=True,
                    matched=len(matched),
                    processed=0,
                    skipped=0,
                    errors=(),
                    message_ids=tuple(matched),
                )
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                matched = await self._select_batch_ids(
                    cursor,
                    queue,
                    table=table,
                    time_col=time_col,
                    expected_status=expected_status,
                    error_type=error_type,
                    workflow_id=workflow_id,
                    since=since,
                    until=until,
                    limit=limit,
                )
                if matched:
                    await cursor.executemany(
                        f"DELETE FROM {table} WHERE queue=? AND message_id=?",
                        [(queue, mid) for mid in matched],
                    )
                    await cursor.executemany(
                        "DELETE FROM messages WHERE id=? AND queue=? AND status=?",
                        [(mid, queue, expected_status.value) for mid in matched],
                    )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        return AdminBatchResult(
            queue=queue,
            dry_run=False,
            matched=len(matched),
            processed=len(matched),
            skipped=0,
            errors=(),
            message_ids=tuple(matched),
        )

    async def replay_dead_letters(
        self,
        queue: str,
        *,
        error_type: str | None = None,
        workflow_id: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 100,
        dry_run: bool = True,
        reset_attempt: bool = True,
        target_queue: str | None = None,
        reuse_dedup: bool | None = None,
        dedup_mode: str | None = None,
        dedup_scope: str | None = None,
        dedup_key: str | None = None,
        dedup_ttl: timedelta | None = None,
    ) -> AdminBatchResult:
        """Preview or replay bounded matching DLQ records."""
        if not isinstance(reset_attempt, bool):
            raise ValidationError("reset_attempt 必须是布尔值")

        async def _replay_one(message_id: str) -> None:
            await self.replay_dead_letter(
                queue,
                message_id,
                reset_attempt=reset_attempt,
                target_queue=target_queue,
                reuse_dedup=reuse_dedup,
                dedup_mode=dedup_mode,
                dedup_scope=dedup_scope,
                dedup_key=dedup_key,
                dedup_ttl=dedup_ttl,
            )

        return await self._replay_batch(
            queue,
            table="dead_letters",
            time_col="failed_at",
            expected_status=MessageStatus.DEAD_LETTERED,
            replay_one=_replay_one,
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
            target_queue=target_queue,
            reuse_dedup=reuse_dedup,
            dedup_mode=dedup_mode,
            dedup_scope=dedup_scope,
            dedup_key=dedup_key,
            dedup_ttl=dedup_ttl,
        )

    async def replay_expired_messages(
        self,
        queue: str,
        *,
        error_type: str | None = None,
        workflow_id: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 100,
        dry_run: bool = True,
        expires_at: datetime | None = None,
        target_queue: str | None = None,
        reuse_dedup: bool | None = None,
        dedup_mode: str | None = None,
        dedup_scope: str | None = None,
        dedup_key: str | None = None,
        dedup_ttl: timedelta | None = None,
    ) -> AdminBatchResult:
        """Preview or replay bounded matching EQ records."""
        if expires_at is not None and (
            not isinstance(expires_at, datetime) or expires_at.tzinfo is None
        ):
            raise ValidationError("expires_at 必须带时区")

        async def _replay_one(message_id: str) -> None:
            await self.replay_expired(
                queue,
                message_id,
                expires_at=expires_at,
                reuse_dedup=reuse_dedup,
                dedup_mode=dedup_mode,
                target_queue=target_queue,
                dedup_scope=dedup_scope,
                dedup_key=dedup_key,
                dedup_ttl=dedup_ttl,
            )

        return await self._replay_batch(
            queue,
            table="expired_messages",
            time_col="expired_at",
            expected_status=MessageStatus.EXPIRED,
            replay_one=_replay_one,
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
            target_queue=target_queue,
            reuse_dedup=reuse_dedup,
            dedup_mode=dedup_mode,
            dedup_scope=dedup_scope,
            dedup_key=dedup_key,
            dedup_ttl=dedup_ttl,
        )

    async def _replay_batch(
        self,
        queue: str,
        *,
        table: str,
        time_col: str,
        expected_status: MessageStatus,
        replay_one: Any,
        error_type: str | None,
        workflow_id: str | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
        dry_run: bool,
        target_queue: str | None,
        reuse_dedup: bool | None,
        dedup_mode: str | None,
        dedup_scope: str | None,
        dedup_key: str | None,
        dedup_ttl: timedelta | None,
    ) -> AdminBatchResult:
        self._broker._validate_queue(queue)
        if target_queue is not None:
            self._broker._validate_queue(target_queue)
        limit = validate_batch_filters(
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
        )
        validate_replay_dedup_options(
            dedup_mode=dedup_mode,
            reuse_dedup=reuse_dedup,
            dedup_scope=dedup_scope,
            dedup_key=dedup_key,
            dedup_ttl=dedup_ttl,
            default_dedup_ttl=self._broker._default_dedup_ttl,
        )
        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            cursor = await self._broker._connection.cursor()
            matched = await self._select_batch_ids(
                cursor,
                queue,
                table=table,
                time_col=time_col,
                expected_status=expected_status,
                error_type=error_type,
                workflow_id=workflow_id,
                since=since,
                until=until,
                limit=limit,
            )
        if dry_run:
            return AdminBatchResult(
                queue=queue,
                dry_run=True,
                matched=len(matched),
                processed=0,
                skipped=0,
                errors=(),
                message_ids=tuple(matched),
            )
        processed = 0
        skipped = 0
        errors: list[str] = []
        for message_id in matched:
            try:
                await replay_one(message_id)
            except (ValidationError, SerializerUnavailableError) as exc:
                skipped += 1
                errors.append(f"{message_id}: {type(exc).__name__}: {exc}")
            else:
                processed += 1
        return AdminBatchResult(
            queue=queue,
            dry_run=False,
            matched=len(matched),
            processed=processed,
            skipped=skipped,
            errors=tuple(errors),
            message_ids=tuple(matched),
        )

    async def delete_queue(self, queue: str) -> int:
        """Permanently remove a queue and every message-related record it owns."""

        await self._broker.start()
        async with self._broker._lock:
            assert self._broker._connection is not None
            cursor = await self._broker._connection.cursor()
            try:
                await cursor.execute("BEGIN")
                row = await (
                    await cursor.execute(
                        "SELECT COUNT(*) FROM messages WHERE queue=?", (queue,)
                    )
                ).fetchone()
                assert row is not None
                await cursor.execute(
                    "DELETE FROM dedup_records WHERE message_id IN "
                    "(SELECT id FROM messages WHERE queue=?)",
                    (queue,),
                )
                await cursor.execute("DELETE FROM dead_letters WHERE queue=?", (queue,))
                await cursor.execute(
                    "DELETE FROM expired_messages WHERE queue=?", (queue,)
                )
                await cursor.execute("DELETE FROM messages WHERE queue=?", (queue,))
                await cursor.execute(
                    "DELETE FROM queue_counters WHERE queue=?", (queue,)
                )
                await cursor.execute(
                    "DELETE FROM queue_controls WHERE queue=?", (queue,)
                )
                await cursor.execute(
                    "DELETE FROM queue_rate_limits WHERE queue=?", (queue,)
                )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        return int(row[0])

    async def pause_queue(self, queue: str) -> None:
        """持久化暂停指定队列消费。"""
        await self._broker.pause_queue(queue)

    async def resume_queue(self, queue: str) -> None:
        """恢复已暂停队列的消费。"""
        await self._broker.resume_queue(queue)

    async def is_queue_paused(self, queue: str) -> bool:
        """查询队列当前是否处于暂停状态。"""
        return await self._broker.is_queue_paused(queue)

    def _replay_dedup(
        self,
        message: TaskMessage,
        *,
        reuse_dedup: bool,
        dedup_scope: str | None,
        dedup_key: str | None,
        dedup_ttl: timedelta | None,
    ) -> tuple[TaskMessage, tuple[str, str, timedelta] | None]:
        has_override = (
            dedup_scope is not None or dedup_key is not None or dedup_ttl is not None
        )
        if reuse_dedup and has_override:
            raise ValidationError("reuse_dedup=True 时不能同时指定新的 dedup 参数")
        if reuse_dedup:
            return message, None
        if (dedup_scope is None) != (dedup_key is None):
            raise ValidationError("dedup_scope 与 dedup_key 必须同时提供")
        if dedup_key is None:
            return replace(message, dedup_scope=None, dedup_key=None), None
        ttl = self._broker._default_dedup_ttl if dedup_ttl is None else dedup_ttl
        if ttl is None or ttl.total_seconds() <= 0:
            raise ValidationError("替换 dedup 时必须提供正数 dedup_ttl 或配置默认值")
        assert dedup_scope is not None
        return replace(message, dedup_scope=dedup_scope, dedup_key=dedup_key), (
            dedup_scope,
            dedup_key,
            ttl,
        )

    async def _apply_replay_dedup(
        self,
        cursor: aiosqlite.Cursor,
        message_id: str,
        replacement: tuple[str, str, timedelta] | None,
        now: datetime,
        *,
        reuse_dedup: bool,
    ) -> None:
        if reuse_dedup:
            return
        await cursor.execute(
            "DELETE FROM dedup_records WHERE message_id=?", (message_id,)
        )
        if replacement is None:
            return
        scope, key, ttl = replacement
        await cursor.execute(
            "DELETE FROM dedup_records WHERE scope=? AND dedup_key=? AND expires_at<=?",
            (scope, key, _timestamp(now)),
        )
        existing = await (
            await cursor.execute(
                "SELECT message_id FROM dedup_records WHERE scope=? AND dedup_key=?",
                (scope, key),
            )
        ).fetchone()
        if existing is not None and existing["message_id"] != message_id:
            raise ValidationError("新的 dedup key 已关联到其他消息")
        await cursor.execute(
            "INSERT INTO dedup_records(scope, dedup_key, message_id, expires_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(scope, dedup_key) DO UPDATE SET message_id=excluded.message_id, expires_at=excluded.expires_at",
            (scope, key, message_id, _timestamp(now + ttl)),
        )

    async def replay_dead_letter(
        self,
        queue: str,
        message_id: str,
        *,
        reset_attempt: bool = True,
        target_queue: str | None = None,
        payload: Any = None,
        replace_payload: bool = False,
        payload_type: type[Any] | None = None,
        metadata: Mapping[str, Any] | None = None,
        reuse_dedup: bool | None = None,
        dedup_mode: str | None = None,
        dedup_scope: str | None = None,
        dedup_key: str | None = None,
        dedup_ttl: timedelta | None = None,
    ) -> None:
        await self._broker.start()
        mode = resolve_replay_dedup_mode(
            dedup_mode=dedup_mode,
            reuse_dedup=reuse_dedup,
            has_replacement=dedup_scope is not None
            or dedup_key is not None
            or dedup_ttl is not None,
        )
        async with self._broker._lock:
            assert self._broker._connection is not None
            cursor = await self._broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                row = await (
                    await cursor.execute(
                        "SELECT m.* FROM messages m JOIN dead_letters d ON d.message_id=m.id "
                        "WHERE d.queue=? AND m.id=?",
                        (queue, message_id),
                    )
                ).fetchone()
                if row is None:
                    raise ValidationError("未找到指定死信")
                message = self._broker._decode_message(
                    row["envelope"], row["serializer_name"], row["serializer_version"]
                )
                replayed = self._broker._reconstruct_replay_message(
                    message,
                    queue=target_queue or message.queue,
                    payload=payload
                    if replace_payload or payload is not None
                    else PAYLOAD_UNSET,
                    payload_type=payload_type,
                    metadata=metadata,
                )
                replayed, replacement = self._replay_dedup(
                    replayed,
                    reuse_dedup=mode == "keep",
                    dedup_scope=dedup_scope,
                    dedup_key=dedup_key,
                    dedup_ttl=dedup_ttl,
                )
                await self._apply_replay_dedup(
                    cursor,
                    message_id,
                    replacement,
                    self._broker._now(),
                    reuse_dedup=mode == "keep",
                )
                await cursor.execute(
                    "UPDATE messages SET queue=?, envelope=?, status=?, attempt=?, priority=?, rate_limit_key=?, consumer_id=NULL, "
                    "delivery_id=NULL, lease_token=NULL, claimed_at=NULL, lease_until=NULL, "
                    "cleanup_at=NULL, last_action='replayed' WHERE id=?",
                    (
                        replayed.queue,
                        self._broker._message_json(replayed),
                        MessageStatus.READY.value,
                        0 if reset_attempt else row["attempt"],
                        replayed.priority,
                        replayed.rate_limit_key,
                        message_id,
                    ),
                )
                await cursor.execute(
                    "DELETE FROM dead_letters WHERE message_id=?", (message_id,)
                )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise

    async def replay_expired(
        self,
        queue: str,
        message_id: str,
        *,
        expires_at: datetime | None,
        reuse_dedup: bool | None = None,
        dedup_mode: str | None = None,
        target_queue: str | None = None,
        dedup_scope: str | None = None,
        dedup_key: str | None = None,
        dedup_ttl: timedelta | None = None,
    ) -> None:
        if expires_at is not None and expires_at.tzinfo is None:
            raise ValidationError("expires_at 必须带时区")
        await self._broker.start()
        mode = resolve_replay_dedup_mode(
            dedup_mode=dedup_mode,
            reuse_dedup=reuse_dedup,
            has_replacement=dedup_scope is not None
            or dedup_key is not None
            or dedup_ttl is not None,
        )
        async with self._broker._lock:
            assert self._broker._connection is not None
            cursor = await self._broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                row = await (
                    await cursor.execute(
                        "SELECT m.* FROM messages m JOIN expired_messages e ON e.message_id=m.id "
                        "WHERE e.queue=? AND m.id=?",
                        (queue, message_id),
                    )
                ).fetchone()
                if row is None:
                    raise ValidationError("未找到指定过期消息")
                message = self._broker._reconstruct_replay_message(
                    self._broker._decode_message(
                        row["envelope"],
                        row["serializer_name"],
                        row["serializer_version"],
                    ),
                    queue=target_queue or row["queue"],
                    expires_at=expires_at,
                )
                message, replacement = self._replay_dedup(
                    message,
                    reuse_dedup=mode == "keep",
                    dedup_scope=dedup_scope,
                    dedup_key=dedup_key,
                    dedup_ttl=dedup_ttl,
                )
                await self._apply_replay_dedup(
                    cursor,
                    message_id,
                    replacement,
                    self._broker._now(),
                    reuse_dedup=mode == "keep",
                )
                await cursor.execute(
                    "UPDATE messages SET queue=?, envelope=?, status=?, expires_at=?, priority=?, rate_limit_key=?, consumer_id=NULL, "
                    "delivery_id=NULL, lease_token=NULL, claimed_at=NULL, lease_until=NULL, "
                    "cleanup_at=NULL, last_action='replayed' WHERE id=?",
                    (
                        message.queue,
                        self._broker._message_json(message),
                        MessageStatus.READY.value,
                        _timestamp(expires_at) if expires_at else None,
                        message.priority,
                        message.rate_limit_key,
                        message_id,
                    ),
                )
                await cursor.execute(
                    "DELETE FROM expired_messages WHERE message_id=?", (message_id,)
                )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
