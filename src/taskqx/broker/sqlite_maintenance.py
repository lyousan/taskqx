"""SQLite maintenance transaction orchestration."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

import aiosqlite

from ..errors import ValidationError
from ..observability import event, metric
from ..types import MessageStatus
from ._time import timestamp as _timestamp
from .sqlite_migrations import sqlite_transaction

if TYPE_CHECKING:
    from .sqlite import SQLiteBroker

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class MaintenanceEvent:
    name: str
    status: str
    envelope: bytes
    serializer_name: str
    serializer_version: str
    delivery_id: str | None
    consumer_id: str | None
    attempt: int
    reason: str | None = None
    error_type: str | None = None
    metric_name: str | None = None


class SQLiteMaintenance:
    """Commit maintenance transitions before publishing their observations."""

    def __init__(self, broker: SQLiteBroker) -> None:
        self._broker = broker
        self._last_inline_cleanup: dict[str, float] = {}
        self._last_inline_maintenance: dict[str, float] = {}

    def should_run_inline_maintenance(self, queue: str | None) -> bool:
        """Return True when inline claim-path maintenance is enabled and due for ``queue``."""
        if queue is None:
            return True
        if not self._broker._inline_maintenance_enabled(queue):
            return False
        interval = self._broker._inline_maintenance_interval_seconds(queue)
        if interval <= 0:
            return True
        last_run = self._last_inline_maintenance.get(queue)
        if last_run is None:
            return True
        return (time.monotonic() - last_run) >= interval

    def mark_inline_maintenance_ran(self, queue: str | None) -> None:
        """Record completion timestamp for per-queue inline maintenance throttling."""
        if queue is not None:
            self._last_inline_maintenance[queue] = time.monotonic()

    def should_run_inline_cleanup(self, queue: str | None) -> bool:
        """Throttle inline claim-path cleanup using monotonic interval."""
        if queue is None:
            return True
        config = self._broker._auto_cleanup(queue)
        now_mono = time.monotonic()
        last_run = self._last_inline_cleanup.get(queue)
        if (
            last_run is not None
            and now_mono - last_run < config.interval.total_seconds()
        ):
            return False
        self._last_inline_cleanup[queue] = now_mono
        return True

    async def run(
        self, queue: str | None = None, *, batch_size: int | None = None
    ) -> int:
        if batch_size is not None and (
            isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0
        ):
            raise ValidationError("batch_size 必须为正整数")
        broker = self._broker
        broker._ensure_open()
        await broker.start()
        async with broker._lock:
            assert broker._connection is not None
            async with sqlite_transaction(broker._connection) as cursor:
                count, events, cleaned_counts = await self.maintain_detail(
                    cursor, broker._now(), queue, batch_size=batch_size
                )
        self.mark_inline_maintenance_ran(queue)
        await broker._emit_maintenance_events(events)
        for item_queue, cleaned in cleaned_counts.items():
            if cleaned > 0:
                await metric(broker.metrics, "cleaned_total", cleaned, queue=item_queue)
        return count

    async def cleanup(
        self, queue: str | None = None, *, limit: int | None = None
    ) -> int:
        """Delete due terminal messages atomically in bounded batches."""
        broker = self._broker
        broker._ensure_open()
        if queue is not None:
            broker._validate_queue(queue)
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or limit < 1
        ):
            raise ValidationError("limit 必须为正整数或 None")
        await broker.start()
        async with broker._lock:
            assert broker._connection is not None
            async with sqlite_transaction(broker._connection) as cursor:
                counts = await self.cleanup_due(
                    cursor, broker._now(), queue, limit=limit
                )
        total = 0
        for item_queue, cleaned in counts.items():
            total += cleaned
            if cleaned > 0:
                await metric(broker.metrics, "cleaned_total", cleaned, queue=item_queue)
        return total

    async def cleanup_due(
        self,
        cursor: aiosqlite.Cursor,
        now: datetime,
        queue: str | None = None,
        *,
        limit: int | None = None,
    ) -> dict[str, int]:
        """Remove due terminal messages and matching audit rows inside a transaction."""
        broker = self._broker
        now_ts = _timestamp(now)
        if queue is None:
            rows = tuple(
                await (
                    await cursor.execute(
                        "SELECT DISTINCT queue FROM messages "
                        "WHERE cleanup_at IS NOT NULL AND cleanup_at<=? ORDER BY queue",
                        (now_ts,),
                    )
                ).fetchall()
            )
            counts: dict[str, int] = {}
            remaining = limit
            for row in rows:
                if remaining is not None and remaining <= 0:
                    break
                item_queue = str(row["queue"])
                sub_counts = await self.cleanup_due(
                    cursor, now, item_queue, limit=remaining
                )
                for q_name, count in sub_counts.items():
                    counts[q_name] = counts.get(q_name, 0) + count
                    if remaining is not None:
                        remaining -= count
            return counts

        config = broker._auto_cleanup(queue)
        statuses = sorted(status.value for status in config.statuses)
        if not statuses:
            return {}
        effective_limit = config.batch_size if limit is None else limit
        placeholders = ", ".join("?" for _ in statuses)
        selected = tuple(
            await (
                await cursor.execute(
                    f"SELECT id, status FROM messages WHERE queue=? AND status IN ({placeholders}) "
                    "AND cleanup_at IS NOT NULL AND cleanup_at<=? "
                    "ORDER BY cleanup_at, id LIMIT ?",
                    (queue, *statuses, now_ts, effective_limit),
                )
            ).fetchall()
        )
        if not selected:
            return {}
        dead_letter_ids = [
            (row["id"],)
            for row in selected
            if row["status"] == MessageStatus.DEAD_LETTERED.value
        ]
        expired_ids = [
            (row["id"],)
            for row in selected
            if row["status"] == MessageStatus.EXPIRED.value
        ]
        all_ids = [(row["id"],) for row in selected]
        if dead_letter_ids:
            await cursor.executemany(
                "DELETE FROM dead_letters WHERE message_id=?", dead_letter_ids
            )
        if expired_ids:
            await cursor.executemany(
                "DELETE FROM expired_messages WHERE message_id=?", expired_ids
            )
        await cursor.executemany("DELETE FROM messages WHERE id=?", all_ids)
        return {queue: len(all_ids)}

    def event(
        self,
        row: aiosqlite.Row,
        name: str,
        status: str,
        *,
        reason: str | None = None,
        error_type: str | None = None,
        metric_name: str | None = None,
    ) -> MaintenanceEvent:
        return MaintenanceEvent(
            name,
            status,
            row["envelope"],
            row["serializer_name"],
            row["serializer_version"],
            row["delivery_id"],
            row["consumer_id"],
            row["attempt"],
            reason,
            error_type,
            metric_name,
        )

    async def emit(self, events: list[MaintenanceEvent]) -> None:
        broker = self._broker
        for item in events:
            try:
                message = broker._decode_message(
                    item.envelope, item.serializer_name, item.serializer_version
                )
                if item.metric_name is not None:
                    await metric(broker.metrics, item.metric_name, queue=message.queue)
                await event(
                    broker.middleware,
                    item.name,
                    message,
                    status=item.status,
                    delivery_id=item.delivery_id,
                    consumer_id=item.consumer_id,
                    attempt=item.attempt,
                    reason=item.reason,
                    error_type=item.error_type,
                    backend="sqlite",
                    event_sink=broker.event_sink,
                    serializer_name=item.serializer_name,
                    serializer_version=item.serializer_version,
                )
            except Exception:
                logger.exception(
                    "taskqx failed to publish committed maintenance event",
                    extra={"event": item.name},
                )

    async def maintain(
        self,
        cursor: aiosqlite.Cursor,
        now: datetime,
        queue: str | None = None,
        *,
        inline: bool = False,
    ) -> tuple[int, list[MaintenanceEvent]]:
        """Apply due, expiry, lease-reclaim, auto-cleanup and ACK-tombstone pruning."""
        count, events, _ = await self.maintain_detail(
            cursor, now, queue, inline=inline
        )
        return count, events

    async def maintain_detail(
        self,
        cursor: aiosqlite.Cursor,
        now: datetime,
        queue: str | None = None,
        *,
        inline: bool = False,
        batch_size: int | None = None,
    ) -> tuple[int, list[MaintenanceEvent], dict[str, int]]:
        """Apply due, expiry, lease-reclaim, auto-cleanup and ACK-tombstone pruning."""
        broker = self._broker
        predicate, params = ("", []) if queue is None else (" AND queue=?", [queue])
        limit_sql, limit_params = (
            ("", []) if batch_size is None else (" LIMIT ?", [batch_size])
        )
        events: list[MaintenanceEvent] = []
        expired = tuple(
            await (
                await cursor.execute(
                    "SELECT * FROM messages WHERE status IN (?, ?, ?) AND expires_at IS NOT NULL AND expires_at<=?"
                    + predicate
                    + limit_sql,
                    [
                        MessageStatus.READY.value,
                        MessageStatus.DELAYED.value,
                        MessageStatus.LEASED.value,
                        _timestamp(now),
                        *params,
                        *limit_params,
                    ],
                )
            ).fetchall()
        )
        for row in expired:
            await broker._state_machine.expire(
                cursor, row["id"], now, MessageStatus(row["status"]), row["attempt"]
            )
            events.append(
                self.event(
                    row,
                    "expired",
                    MessageStatus.EXPIRED.value,
                    reason=f"expired_from:{row['status']}",
                    metric_name="expired_total",
                )
            )
        due = tuple(
            await (
                await cursor.execute(
                    "SELECT * FROM messages WHERE status=? AND available_at IS NOT NULL AND available_at<=?"
                    + predicate
                    + limit_sql,
                    [MessageStatus.DELAYED.value, _timestamp(now), *params, *limit_params],
                )
            ).fetchall()
        )
        for row in due:
            await cursor.execute(
                "UPDATE messages SET status=?, available_at=NULL, last_action='due' WHERE id=?",
                (MessageStatus.READY.value, row["id"]),
            )
            events.append(self.event(row, "due", MessageStatus.READY.value))
        leases = tuple(
            await (
                await cursor.execute(
                    "SELECT * FROM messages WHERE status=? AND lease_until<=?"
                    + predicate
                    + limit_sql,
                    [MessageStatus.LEASED.value, _timestamp(now), *params, *limit_params],
                )
            ).fetchall()
        )
        for row in leases:
            if row["attempt"] >= row["max_attempts"]:
                await broker._state_machine.dead_letter(
                    cursor, row, now, "lease_timeout", "租约超时且已达到最大尝试次数"
                )
                events.append(
                    self.event(
                        row,
                        "dead_lettered",
                        MessageStatus.DEAD_LETTERED.value,
                        reason="租约超时且已达到最大尝试次数",
                        metric_name="dead_lettered_total",
                    )
                )
            else:
                await cursor.execute(
                    "UPDATE messages SET status=?, last_delivery_id=delivery_id, last_consumer_id=consumer_id, consumer_id=NULL, delivery_id=NULL, lease_token=NULL, claimed_at=NULL, lease_until=NULL, last_action='reclaimed', last_reason=? WHERE id=?",
                    (MessageStatus.READY.value, "租约超时", row["id"]),
                )
                await broker._state_machine.counter(
                    cursor, row["queue"], "reclaimed_total"
                )
                events.append(
                    self.event(
                        row,
                        "reclaimed",
                        MessageStatus.READY.value,
                        reason="租约超时",
                        metric_name="reclaimed_total",
                    )
                )
        cleaned_counts: dict[str, int] = {}
        retained_ids: list[tuple[Any]] = []
        run_cleanup_pass = (not inline) or self.should_run_inline_cleanup(queue)
        if run_cleanup_pass:
            cleaned_counts = await self.cleanup_due(cursor, now, queue)
            retention_limit_sql = ""
            retention_params: list[Any] = [
                MessageStatus.ACKED.value,
                _timestamp(now),
                *params,
            ]
            if queue is not None:
                retention_limit_sql = " LIMIT ?"
                retention_params.append(broker._auto_cleanup(queue).batch_size)
            retained = tuple(
                await (
                    await cursor.execute(
                        "SELECT id FROM messages WHERE status=? AND retention_until IS NOT NULL AND retention_until<=?"
                        + predicate
                        + retention_limit_sql,
                        retention_params,
                    )
                ).fetchall()
            )
            retained_ids = [(row["id"],) for row in retained]
            if retained_ids:
                await cursor.executemany(
                    "UPDATE messages SET envelope=X'', payload_pruned=1, retention_until=NULL WHERE id=?",
                    retained_ids,
                )
        cleaned_total = sum(cleaned_counts.values())
        return (
            len(expired) + len(due) + len(leases) + cleaned_total + len(retained_ids),
            events,
            cleaned_counts,
        )
