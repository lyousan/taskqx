"""SQLite delivery state transitions.

The Broker owns connection lifecycle; this object owns delivery transitions.
"""

from __future__ import annotations

import logging
import math
import traceback
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

import aiosqlite

from ..config import RateLimitConfig
from ..errors import LeaseLostError, ValidationError
from ..observability import event, metric, queue_wait_seconds
from ..types import CancelResult, FinishOutcome, MessageStatus
from ._time import datetime_from_timestamp as _datetime
from ._time import timestamp as _timestamp
from .sqlite_components import SQLiteDelivery
from .sqlite_maintenance import MaintenanceEvent

if TYPE_CHECKING:
    from .sqlite import SQLiteBroker, _MaintenanceEvent

logger = logging.getLogger(__name__)
_MAX_CONCURRENCY_DEFER_SECONDS = 0.02
_MAX_DEFER_SCAN_STEPS = 256
_MAX_SKIPPED_RATE_KEYS = 500


class SQLiteStateMachine:
    """Execute SQLite delivery transitions within the broker transaction boundary."""

    def __init__(self, broker: SQLiteBroker) -> None:
        self._broker = broker

    async def claim(
        self, queue: str, consumer_id: str, lease_seconds: float
    ) -> SQLiteDelivery | None:
        broker = self._broker
        await broker.start()
        now = broker._now()
        now_ts = _timestamp(now)
        now_us = round(now_ts * 1_000_000)
        config = broker._queue_config(queue)
        max_concurrency = config.max_concurrency
        rate_limit = config.rate_limit
        maintenance_events: list[_MaintenanceEvent] = []
        cleaned_counts: dict[str, int] = {}
        updated: aiosqlite.Row | None = None
        delivery_id = token = ""
        lease_until = now
        run_inline_maintenance = broker._maintenance.should_run_inline_maintenance(queue)
        async with broker._lock:
            broker._ensure_open()
            assert broker._connection is not None
            cursor = await broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                if run_inline_maintenance:
                    (
                        _,
                        maintenance_events,
                        cleaned_counts,
                    ) = await broker._maintenance.maintain_detail(
                        cursor, now, queue, inline=True
                    )
                paused_row = await (
                    await cursor.execute(
                        "SELECT paused FROM queue_controls WHERE queue=?",
                        (queue,),
                    )
                ).fetchone()
                if paused_row is None or int(paused_row[0]) != 1:
                    updated, delivery_id, token, lease_until = (
                        await self._claim_ready_row(
                            cursor,
                            queue=queue,
                            consumer_id=consumer_id,
                            lease_seconds=lease_seconds,
                            now=now,
                            now_us=now_us,
                            max_concurrency=max_concurrency,
                            rate_limit=rate_limit,
                            maintenance_events=maintenance_events,
                        )
                    )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        if run_inline_maintenance:
            broker._maintenance.mark_inline_maintenance_ran(queue)
        await broker._emit_maintenance_events(maintenance_events)
        for item_queue, cleaned in cleaned_counts.items():
            if cleaned > 0:
                await metric(broker.metrics, "cleaned_total", cleaned, queue=item_queue)
        if updated is None:
            return None
        message = broker._decode_message(
            updated["envelope"],
            updated["serializer_name"],
            updated["serializer_version"],
        )
        delivery = SQLiteDelivery(
            broker,
            message,
            delivery_id,
            token,
            consumer_id,
            updated["attempt"],
            now,
            lease_until,
        )
        await broker.middleware.emit("after_claim", delivery)
        await metric(broker.metrics, "claimed_total", queue=queue)
        await metric(
            broker.metrics,
            "queue_wait_duration",
            queue_wait_seconds(delivery.claimed_at, message),
            queue=queue,
        )
        await event(
            broker.middleware,
            "claimed",
            message,
            status=MessageStatus.LEASED.value,
            delivery=delivery,
            backend="sqlite",
            event_sink=broker.event_sink,
            serializer_name=broker._serializer.name,
            serializer_version=broker._serializer.version,
        )
        return delivery

    async def _claim_ready_row(
        self,
        cursor: aiosqlite.Cursor,
        *,
        queue: str,
        consumer_id: str,
        lease_seconds: float,
        now: datetime,
        now_us: int,
        max_concurrency: int | None,
        rate_limit: RateLimitConfig | None,
        maintenance_events: list[_MaintenanceEvent],
    ) -> tuple[aiosqlite.Row | None, str, str, datetime]:
        broker = self._broker
        throttled_keys: set[str] = set()
        queue_throttled = False
        for step in range(_MAX_DEFER_SCAN_STEPS + _MAX_SKIPPED_RATE_KEYS):
            if step < _MAX_DEFER_SCAN_STEPS:
                row = await (
                    await cursor.execute(
                        "SELECT * FROM messages WHERE queue=? AND status=? "
                        "ORDER BY priority DESC, created_at ASC, id ASC LIMIT 1",
                        (queue, MessageStatus.READY.value),
                    )
                ).fetchone()
            else:
                if len(throttled_keys) >= _MAX_SKIPPED_RATE_KEYS:
                    return None, "", "", now
                row = await self._select_unthrottled_ready_row(
                    cursor,
                    queue=queue,
                    queue_throttled=queue_throttled,
                    throttled_keys=throttled_keys,
                )
            if row is None:
                return None, "", "", now
            if max_concurrency is not None:
                leased_row = await (
                    await cursor.execute(
                        "SELECT COUNT(*) FROM messages WHERE queue=? AND status=?",
                        (queue, MessageStatus.LEASED.value),
                    )
                ).fetchone()
                assert leased_row is not None
                if int(leased_row[0]) >= max_concurrency:
                    defer_us = max(1, round(_MAX_CONCURRENCY_DEFER_SECONDS * 1_000_000))
                    await self._defer_throttled_row(
                        cursor,
                        row,
                        consumer_id=consumer_id,
                        available_at=(now_us + defer_us) / 1_000_000.0,
                        reason="max_concurrency",
                        maintenance_events=maintenance_events,
                    )
                    return None, "", "", now
            if rate_limit is not None:
                raw_rkey = row["rate_limit_key"]
                defer_at = await self._consume_rate_limit_token(
                    cursor,
                    queue=queue,
                    raw_rkey=raw_rkey,
                    now_us=now_us,
                    rate_limit=rate_limit,
                )
                if defer_at is not None:
                    await self._defer_throttled_row(
                        cursor,
                        row,
                        consumer_id=consumer_id,
                        available_at=defer_at,
                        reason="rate_limit",
                        maintenance_events=maintenance_events,
                    )
                    if raw_rkey:
                        throttled_keys.add(str(raw_rkey))
                    else:
                        queue_throttled = True
                    continue
            delivery_id, token = broker._id_factory(), broker._id_factory()
            lease_until = now + timedelta(seconds=lease_seconds)
            await cursor.execute(
                "UPDATE messages SET status=?, attempt=attempt+1, consumer_id=?, delivery_id=?, "
                "lease_token=?, claimed_at=?, lease_until=?, last_action=NULL WHERE id=?",
                (
                    MessageStatus.LEASED.value,
                    consumer_id,
                    delivery_id,
                    token,
                    _timestamp(now),
                    _timestamp(lease_until),
                    row["id"],
                ),
            )
            updated = await (
                await cursor.execute("SELECT * FROM messages WHERE id=?", (row["id"],))
            ).fetchone()
            return updated, delivery_id, token, lease_until
        return None, "", "", now

    @staticmethod
    async def _consume_rate_limit_token(
        cursor: aiosqlite.Cursor,
        *,
        queue: str,
        raw_rkey: str | None,
        now_us: int,
        rate_limit: RateLimitConfig,
    ) -> float | None:
        """Consume 1 token if available, or return the deferred ``available_at`` epoch."""
        bucket_key = f"k:{raw_rkey}" if raw_rkey else "__queue__"
        rl_row = await (
            await cursor.execute(
                "SELECT tokens, updated_at FROM queue_rate_limits WHERE queue=? AND limit_key=?",
                (queue, bucket_key),
            )
        ).fetchone()
        if rl_row is None:
            tokens = float(rate_limit.burst)
            elapsed_us = 0
        else:
            tokens = float(rl_row["tokens"])
            elapsed_us = max(
                0, now_us - round(float(rl_row["updated_at"]) * 1_000_000)
            )
        refilled = min(
            float(rate_limit.burst),
            tokens + (elapsed_us / 1_000_000.0) * rate_limit.rate_per_second,
        )
        if refilled < 1.0 - 1e-12:
            raw_wait = (1.0 - refilled) / rate_limit.rate_per_second
            wait_us = max(1, math.ceil(raw_wait * 1_000_000.0 - 1e-9))
            return (now_us + wait_us) / 1_000_000.0
        remaining = max(0.0, refilled - 1.0)
        await cursor.execute(
            "INSERT INTO queue_rate_limits(queue, limit_key, tokens, updated_at) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(queue, limit_key) DO UPDATE SET "
            "tokens=excluded.tokens, updated_at=excluded.updated_at",
            (queue, bucket_key, remaining, now_us / 1_000_000.0),
        )
        return None

    @staticmethod
    async def _select_unthrottled_ready_row(
        cursor: aiosqlite.Cursor,
        *,
        queue: str,
        queue_throttled: bool,
        throttled_keys: set[str],
    ) -> aiosqlite.Row | None:
        clauses = ["queue=?", "status=?"]
        params: list[object] = [queue, MessageStatus.READY.value]
        if queue_throttled:
            clauses.append("rate_limit_key IS NOT NULL")
        if throttled_keys:
            placeholders = ", ".join("?" for _ in throttled_keys)
            if queue_throttled:
                clauses.append(f"rate_limit_key NOT IN ({placeholders})")
            else:
                clauses.append(
                    f"(rate_limit_key IS NULL OR rate_limit_key NOT IN ({placeholders}))"
                )
            params.extend(sorted(throttled_keys))
        sql = (
            f"SELECT * FROM messages WHERE {' AND '.join(clauses)} "
            "ORDER BY priority DESC, created_at ASC, id ASC LIMIT 1"
        )
        return await (await cursor.execute(sql, params)).fetchone()

    @staticmethod
    async def _defer_throttled_row(
        cursor: aiosqlite.Cursor,
        row: aiosqlite.Row,
        *,
        consumer_id: str,
        available_at: float,
        reason: str,
        maintenance_events: list[_MaintenanceEvent],
    ) -> None:
        await cursor.execute(
            "UPDATE messages SET status=?, available_at=?, last_action='rate_limited', "
            "last_reason=? WHERE id=?",
            (MessageStatus.DELAYED.value, available_at, reason, row["id"]),
        )
        maintenance_events.append(
            MaintenanceEvent(
                "rate_limited",
                MessageStatus.DELAYED.value,
                row["envelope"],
                row["serializer_name"],
                row["serializer_version"],
                None,
                consumer_id,
                row["attempt"],
                reason,
                None,
                "rate_limited_total",
            )
        )

    async def extend(self, delivery: SQLiteDelivery, seconds: float | None) -> datetime:
        broker = self._broker
        await broker.start()
        period = seconds if seconds is not None else delivery._lease_seconds
        if period <= 0:
            raise ValidationError("续租时长必须为正数")
        now = broker._now()
        expired_event: _MaintenanceEvent | None = None
        async with broker._lock:
            broker._ensure_open()
            assert broker._connection is not None
            cursor = await broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                row = await (
                    await cursor.execute(
                        "SELECT * FROM messages WHERE id=?", (delivery.message.id,)
                    )
                ).fetchone()
                if (
                    row is None
                    or row["status"] != MessageStatus.LEASED.value
                    or row["delivery_id"] != delivery.delivery_id
                    or row["lease_token"] != delivery._lease_token
                    or row["lease_until"] <= _timestamp(now)
                ):
                    raise LeaseLostError("租约已经失效，不能续租")
                until = now + timedelta(seconds=period)
                if row["expires_at"] is not None:
                    until = min(until, _datetime(row["expires_at"]) or until)
                if until <= now:
                    await broker._expire(
                        cursor, row["id"], now, MessageStatus.LEASED, row["attempt"]
                    )
                    expired_event = broker._maintenance_event(
                        row,
                        "expired",
                        MessageStatus.EXPIRED.value,
                        reason="expired_during_lease_extension",
                        metric_name="expired_total",
                    )
                    await cursor.execute("COMMIT")
                else:
                    await cursor.execute(
                        "UPDATE messages SET lease_until=? WHERE id=?",
                        (_timestamp(until), row["id"]),
                    )
                    await cursor.execute("COMMIT")
                    return until
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        assert expired_event is not None
        await broker._emit_maintenance_events([expired_event])
        raise LeaseLostError("消息已过期")

    async def finish(
        self,
        delivery: SQLiteDelivery,
        action: str,
        reason: str | None = None,
        error: BaseException | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome:
        broker = self._broker
        await broker.start()
        now = broker._now()
        cleaned_immediately = False
        lease_lost_message: str | None = None
        async with broker._lock:
            broker._ensure_open()
            assert broker._connection is not None
            cursor = await broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                row = await (
                    await cursor.execute(
                        "SELECT * FROM messages WHERE id=?", (delivery.message.id,)
                    )
                ).fetchone()
                if row is None:
                    lease_lost_message = "消息不存在"
                elif (
                    row["last_delivery_id"] == delivery.delivery_id
                    and row["last_action"] == action
                    and row["status"] != MessageStatus.LEASED.value
                ):
                    await cursor.execute("COMMIT")
                    return FinishOutcome.IDEMPOTENT
                elif (
                    row["status"] != MessageStatus.LEASED.value
                    or row["delivery_id"] != delivery.delivery_id
                    or row["lease_token"] != delivery._lease_token
                    or row["lease_until"] <= _timestamp(now)
                ):
                    lease_lost_message = "租约已经失效，不能终结当前投递"
                if lease_lost_message is not None:
                    await cursor.execute("ROLLBACK")
                else:
                    assert row is not None
                    if row["expires_at"] is not None and row["expires_at"] <= _timestamp(
                        now
                    ):
                        await broker._expire(
                            cursor, row["id"], now, MessageStatus.LEASED, row["attempt"]
                        )
                        outcome = FinishOutcome.EXPIRED
                    elif action == "ack":
                        acked_ttl = broker._auto_cleanup(row["queue"]).ttl_for(
                            MessageStatus.ACKED
                        )
                        if acked_ttl == timedelta(0):
                            await cursor.execute(
                                "DELETE FROM messages WHERE id=?", (row["id"],)
                            )
                            cleaned_immediately = True
                        else:
                            tombstone_ttl = broker._ack_tombstone_ttl(row["queue"])
                            cleanup_at = (
                                _timestamp(now + acked_ttl)
                                if acked_ttl is not None
                                else None
                            )
                            retention_until = (
                                _timestamp(now + tombstone_ttl)
                                if acked_ttl is None or acked_ttl > tombstone_ttl
                                else None
                            )
                            await cursor.execute(
                                "UPDATE messages SET status=?, last_delivery_id=delivery_id, "
                                "last_consumer_id=consumer_id, consumer_id=NULL, delivery_id=NULL, "
                                "lease_token=NULL, claimed_at=NULL, lease_until=NULL, last_action=?, "
                                "last_reason=NULL, acked_at=?, retention_until=?, cleanup_at=? WHERE id=?",
                                (
                                    MessageStatus.ACKED.value,
                                    action,
                                    _timestamp(now),
                                    retention_until,
                                    cleanup_at,
                                    row["id"],
                                ),
                            )
                        await broker._counter(cursor, row["queue"], "acked_total")
                        outcome = FinishOutcome.ACKED
                    elif action == "retry":
                        if delay is not None and delay.total_seconds() < 0:
                            raise ValidationError("delay 不能为负数")
                        limit = (
                            min(row["max_attempts"], max_attempts)
                            if max_attempts is not None
                            else row["max_attempts"]
                        )
                        if limit < 1:
                            raise ValidationError("max_attempts 必须大于等于 1")
                        if row["attempt"] >= limit:
                            await broker._dead_letter(
                                cursor,
                                row,
                                now,
                                "retry_limit",
                                reason,
                                last_action="retry",
                            )
                            outcome = FinishOutcome.DEAD_LETTERED
                        else:
                            available_at = (
                                now + delay
                                if delay and delay.total_seconds() > 0
                                else None
                            )
                            await cursor.execute(
                                "UPDATE messages SET status=?, available_at=?, last_delivery_id=delivery_id, last_consumer_id=consumer_id, consumer_id=NULL, delivery_id=NULL, lease_token=NULL, claimed_at=NULL, lease_until=NULL, last_action=?, last_reason=? WHERE id=?",
                                (
                                    (
                                        MessageStatus.DELAYED
                                        if available_at
                                        else MessageStatus.READY
                                    ).value,
                                    _timestamp(available_at) if available_at else None,
                                    action,
                                    reason,
                                    row["id"],
                                ),
                            )
                            await broker._counter(cursor, row["queue"], "retried_total")
                            outcome = FinishOutcome.RETRIED
                    else:
                        await broker._dead_letter(
                            cursor, row, now, "reject", reason, error
                        )
                        outcome = FinishOutcome.DEAD_LETTERED
                    await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        if lease_lost_message is not None:
            await metric(
                broker.metrics, "lease_lost_total", queue=delivery.message.queue
            )
            raise LeaseLostError(lease_lost_message, metric_recorded=True)
        event_names = {
            FinishOutcome.ACKED: ("ack", "acked_total"),
            FinishOutcome.RETRIED: ("retry", "retried_total"),
            FinishOutcome.DEAD_LETTERED: ("dead_lettered", "dead_lettered_total"),
            FinishOutcome.EXPIRED: ("expired", "expired_total"),
        }
        event_name, metric_name = event_names[outcome]
        await broker.middleware.emit(f"after_{event_name}", delivery, reason)
        await metric(broker.metrics, metric_name, queue=delivery.message.queue)
        await event(
            broker.middleware,
            event_name,
            delivery.message,
            status=outcome.value,
            delivery=delivery,
            reason=reason,
            error_type=type(error).__name__ if error else None,
            backend="sqlite",
            event_sink=broker.event_sink,
            serializer_name=broker._serializer.name,
            serializer_version=broker._serializer.version,
        )
        if cleaned_immediately:
            await metric(broker.metrics, "cleaned_total", 1, queue=delivery.message.queue)
        return outcome

    async def counter(self, cursor: aiosqlite.Cursor, queue: str, column: str) -> None:
        await cursor.execute(
            "INSERT INTO queue_counters(queue) VALUES (?) ON CONFLICT(queue) DO NOTHING",
            (queue,),
        )
        await cursor.execute(
            f"UPDATE queue_counters SET {column}={column}+1 WHERE queue=?", (queue,)
        )

    async def dead_letter(
        self,
        cursor: aiosqlite.Cursor,
        row: aiosqlite.Row,
        now: datetime,
        source: str,
        reason: str | None,
        error: BaseException | None = None,
        *,
        last_action: str | None = None,
    ) -> None:
        await cursor.execute(
            "INSERT OR REPLACE INTO dead_letters VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                row["id"],
                row["queue"],
                row["attempt"],
                reason,
                source,
                _timestamp(now),
                type(error).__name__ if error else None,
                "".join(traceback.format_exception(error)) if error else None,
            ),
        )
        dlq_ttl = self._broker._auto_cleanup(row["queue"]).ttl_for(
            MessageStatus.DEAD_LETTERED
        )
        cleanup_at = _timestamp(now + dlq_ttl) if dlq_ttl is not None else None
        await cursor.execute(
            "UPDATE messages SET status=?, last_delivery_id=delivery_id, last_consumer_id=consumer_id, consumer_id=NULL, delivery_id=NULL, lease_token=NULL, claimed_at=NULL, lease_until=NULL, last_action=?, last_reason=?, cleanup_at=? WHERE id=?",
            (
                MessageStatus.DEAD_LETTERED.value,
                last_action or source,
                reason,
                cleanup_at,
                row["id"],
            ),
        )
        await self.counter(cursor, row["queue"], "dead_lettered_total")

    async def expire(
        self,
        cursor: aiosqlite.Cursor,
        message_id: str,
        now: datetime,
        old_status: MessageStatus,
        attempt: int,
    ) -> None:
        row = await (
            await cursor.execute(
                "SELECT queue, delivery_id, consumer_id FROM messages WHERE id=?",
                (message_id,),
            )
        ).fetchone()
        if row is None:
            return
        await cursor.execute(
            "INSERT OR REPLACE INTO expired_messages VALUES (?, ?, ?, ?, ?)",
            (message_id, row["queue"], attempt, old_status.value, _timestamp(now)),
        )
        expired_ttl = self._broker._auto_cleanup(row["queue"]).ttl_for(
            MessageStatus.EXPIRED
        )
        cleanup_at = _timestamp(now + expired_ttl) if expired_ttl is not None else None
        await cursor.execute(
            "UPDATE messages SET status=?, last_delivery_id=delivery_id, last_consumer_id=consumer_id, consumer_id=NULL, delivery_id=NULL, lease_token=NULL, claimed_at=NULL, lease_until=NULL, last_action='expired', cleanup_at=? WHERE id=?",
            (MessageStatus.EXPIRED.value, cleanup_at, message_id),
        )

    async def cancel_message(
        self, message_id: str, *, reason: str | None = None
    ) -> CancelResult:
        broker = self._broker
        broker._ensure_open()
        if not isinstance(message_id, str):
            raise ValidationError("message_id 必须是字符串")
        if reason is not None and not isinstance(reason, str):
            raise ValidationError("reason 必须是字符串或 None")
        if not message_id:
            return CancelResult(message_id, False, None)
        await broker.start()
        now = broker._now()
        async with broker._lock:
            broker._ensure_open()
            assert broker._connection is not None
            cursor = await broker._connection.cursor()
            await cursor.execute("BEGIN IMMEDIATE")
            try:
                row = await (
                    await cursor.execute(
                        "SELECT id, queue, status, attempt, envelope, serializer_name, serializer_version "
                        "FROM messages WHERE id=?",
                        (message_id,),
                    )
                ).fetchone()
                if row is None:
                    await cursor.execute("COMMIT")
                    return CancelResult(message_id, False, None)
                current_status = MessageStatus(row["status"])
                if current_status not in (
                    MessageStatus.READY,
                    MessageStatus.DELAYED,
                ):
                    await cursor.execute("COMMIT")
                    return CancelResult(message_id, False, current_status)
                cancelled_ttl = broker._auto_cleanup(row["queue"]).ttl_for(
                    MessageStatus.CANCELLED
                )
                cleanup_at = (
                    _timestamp(now + cancelled_ttl)
                    if cancelled_ttl is not None
                    else None
                )
                await cursor.execute(
                    "UPDATE messages SET status=?, available_at=NULL, last_action='cancelled', "
                    "last_reason=?, cleanup_at=? WHERE id=?",
                    (MessageStatus.CANCELLED.value, reason, cleanup_at, message_id),
                )
                await cursor.execute("COMMIT")
            except Exception:
                await cursor.execute("ROLLBACK")
                raise
        await metric(broker.metrics, "cancelled_total", queue=row["queue"])
        try:
            message = broker._decode_message(
                row["envelope"],
                row["serializer_name"],
                row["serializer_version"],
            )
            await event(
                broker.middleware,
                "cancelled",
                message,
                status=MessageStatus.CANCELLED.value,
                attempt=row["attempt"],
                reason=reason,
                backend="sqlite",
                event_sink=broker.event_sink,
                serializer_name=row["serializer_name"],
                serializer_version=row["serializer_version"],
            )
        except Exception:
            logger.exception(
                "taskqx failed to publish committed cancelled event",
                extra={"message_id": message_id},
            )
        return CancelResult(
            message_id, True, MessageStatus.CANCELLED, reason=reason
        )
