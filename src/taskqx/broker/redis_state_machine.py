"""Redis delivery state transitions and PEL crash-window recovery."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from ..errors import LeaseLostError, ValidationError
from ..observability import metric
from ..types import CancelResult, FinishOutcome, MessageStatus
from ._time import datetime_from_timestamp as _datetime
from ._time import timestamp as _timestamp
from .redis_calls import (
    cancel_message_call,
    claim_call,
    extend_lease_call,
    finish_call,
    is_nogroup_error,
    pel_recover_batch_call,
    priority_message_id,
)
from .redis_components import RedisDelivery

if TYPE_CHECKING:
    from .redis import RedisBroker


def _as_text(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class RedisStateMachine:
    """Own Redis Stream/Lua delivery transitions; broker exposes delegates only."""

    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker
        self._claim_locks: dict[str, asyncio.Lock] = {}

    def _claim_lock(self, queue: str) -> asyncio.Lock:
        lock = self._claim_locks.get(queue)
        if lock is None:
            lock = asyncio.Lock()
            self._claim_locks[queue] = lock
        return lock

    async def claim(
        self, queue: str, consumer_id: str, lease_seconds: float
    ) -> RedisDelivery | None:
        broker = self._broker
        broker._ensure_open()
        if broker._maintenance.should_run_inline_maintenance(queue):
            await broker._maintenance.run(queue, inline=True)
        if await broker.is_queue_paused(queue):
            return None
        for _ in range(256):
            received = await broker._xreadgroup_with_group(
                queue, consumer_id, count=1, block=None
            )
            if not received:
                return None
            _, entries = received[0]
            entry_id, fields = entries[0]
            delivery, throttled_reason, next_top = await self.claim_entry_outcome(
                queue, consumer_id, lease_seconds, _as_text(entry_id), fields
            )
            if delivery is not None:
                return delivery
            if throttled_reason == "rate_limit" and next_top:
                continue
            return None
        return None

    async def claim_entry(
        self,
        queue: str,
        consumer_id: str,
        lease_seconds: float,
        entry_id: str,
        fields: Mapping[Any, Any],
    ) -> RedisDelivery | None:
        delivery, _, _ = await self.claim_entry_outcome(
            queue, consumer_id, lease_seconds, entry_id, fields
        )
        return delivery

    async def claim_entry_outcome(
        self,
        queue: str,
        consumer_id: str,
        lease_seconds: float,
        entry_id: str,
        fields: Mapping[Any, Any],
    ) -> tuple[RedisDelivery | None, str | None, str]:
        broker = self._broker
        broker._ensure_open()
        config = broker._queue_config(queue)
        max_concurrency = config.max_concurrency
        rate_limit = config.rate_limit
        trigger_message_id = _as_text(
            fields.get("message_id", fields.get(b"message_id"))
        )
        target_id = trigger_message_id
        current_entry_id = entry_id
        status = 0
        now: datetime
        delivery_id = ""
        token = ""
        lease_until: datetime
        expired_ids: list[str] = []
        rate_limited_events: list[tuple[str, str]] = []
        last_throttled_reason: str | None = None
        last_next_top = ""
        async with self._claim_lock(queue):
            zrange = getattr(broker._redis, "zrange", None)
            if callable(zrange):
                top_members = await zrange(broker._queue_key(queue, "priority"), 0, 0)
                if top_members:
                    parsed = priority_message_id(_as_text(top_members[0]))
                    if parsed:
                        target_id = parsed
            for _ in range(256):
                now = await broker._now()
                delivery_id, token = broker._id_factory(), broker._id_factory()
                lease_until = now + timedelta(seconds=lease_seconds)
                raw_result = await broker._execute_queue_script(
                    queue,
                    claim_call(
                        broker,
                        queue=queue,
                        message_id=target_id,
                        now=_timestamp(now),
                        consumer_id=consumer_id,
                        delivery_id=delivery_id,
                        token=token,
                        lease_until=_timestamp(lease_until),
                        entry_id=current_entry_id,
                        expired_cleanup_ttl=broker._cleanup_ttl_seconds(
                            queue, MessageStatus.EXPIRED
                        ),
                        trigger_message_id=trigger_message_id,
                        max_concurrency=max_concurrency,
                        rate_per_second=(
                            rate_limit.rate_per_second
                            if rate_limit is not None
                            else None
                        ),
                        burst=rate_limit.burst if rate_limit is not None else None,
                    ),
                )
                if isinstance(raw_result, (list, tuple)):
                    status = int(raw_result[0])
                    next_entry = _as_text(raw_result[1]) if len(raw_result) > 1 else ""
                    next_top = _as_text(raw_result[2]) if len(raw_result) > 2 else ""
                    throttled_reason = (
                        _as_text(raw_result[3]) if len(raw_result) > 3 else ""
                    )
                    throttled_id = (
                        _as_text(raw_result[4]) if len(raw_result) > 4 else target_id
                    )
                else:
                    status = int(raw_result)
                    next_entry = ""
                    next_top = ""
                    throttled_reason = ""
                    throttled_id = target_id
                last_next_top = next_top
                if status == -1:
                    expired_ids.append(target_id)
                    if next_entry:
                        current_entry_id = next_entry
                        target_id = next_top or trigger_message_id
                        continue
                    status = -1
                    break
                if status == -3:
                    if next_entry:
                        current_entry_id = next_entry
                        target_id = next_top or trigger_message_id
                        continue
                    status = -3
                    break
                if status == -4:
                    reason = throttled_reason or "rate_limit"
                    last_throttled_reason = reason
                    rate_limited_events.append((throttled_id or target_id, reason))
                    if reason == "max_concurrency":
                        break
                    if next_entry:
                        current_entry_id = next_entry
                        target_id = next_top or trigger_message_id
                        continue
                    break
                break
            else:
                status = 0
        for expired_id in expired_ids:
            await broker._emit_maintenance_event(
                queue,
                expired_id,
                "expired",
                MessageStatus.EXPIRED.value,
                reason="expired_during_claim",
                metric_name="expired_total",
            )
        for throttled_id, reason in rate_limited_events:
            await broker._observability.rate_limited(
                queue,
                throttled_id,
                consumer_id=consumer_id,
                reason=reason,
            )
        if status <= 0:
            return None, last_throttled_reason, last_next_top
        msg_fields = await broker._redis.hgetall(broker._message_key(queue, target_id))
        delivery = RedisDelivery(
            broker,
            broker._decode(
                msg_fields["envelope"],
                msg_fields.get("serializer_name"),
                msg_fields.get("serializer_version"),
            ),
            delivery_id,
            token,
            consumer_id,
            status,
            now,
            lease_until,
        )
        await broker._observability.claimed(delivery)
        return delivery, None, last_next_top

    async def finish(
        self,
        delivery: RedisDelivery,
        action: str,
        reason: str | None = None,
        error: BaseException | None = None,
        delay: timedelta | None = None,
        max_attempts: int | None = None,
    ) -> FinishOutcome:
        broker = self._broker
        now = await broker._now()
        if delay is not None and delay.total_seconds() < 0:
            raise ValidationError("delay 不能为负数")
        if max_attempts is not None and max_attempts < 1:
            raise ValidationError("max_attempts 必须大于等于 1")
        queue, message_id = delivery.message.queue, delivery.message.id
        error_type = type(error).__name__ if error else ""
        acked_ttl = broker._auto_cleanup(queue).ttl_for(MessageStatus.ACKED)
        result = int(
            await broker._execute_queue_script(
                queue,
                finish_call(
                    broker,
                    queue=queue,
                    message_id=message_id,
                    action=action,
                    delivery_id=delivery.delivery_id,
                    token=delivery._lease_token,
                    now=_timestamp(now),
                    reason=reason or "",
                    error_type=error_type,
                    retry_available_at=_timestamp(now + delay)
                    if delay and delay.total_seconds() > 0
                    else None,
                    max_attempts=max_attempts,
                    ack_tombstone_ttl=broker._ack_tombstone_ttl(queue).total_seconds(),
                    acked_cleanup_ttl=broker._cleanup_ttl_seconds(
                        queue, MessageStatus.ACKED
                    ),
                    expired_cleanup_ttl=broker._cleanup_ttl_seconds(
                        queue, MessageStatus.EXPIRED
                    ),
                    dead_lettered_cleanup_ttl=broker._cleanup_ttl_seconds(
                        queue, MessageStatus.DEAD_LETTERED
                    ),
                ),
            )
        )
        if result == 0:
            await metric(broker.metrics, "lease_lost_total", queue=queue)
            raise LeaseLostError(
                "租约已经失效，不能终结当前投递", metric_recorded=True
            )
        if result == 2:
            return FinishOutcome.IDEMPOTENT
        outcome = {
            3: FinishOutcome.EXPIRED,
            4: FinishOutcome.ACKED,
            5: FinishOutcome.RETRIED,
            6: FinishOutcome.DEAD_LETTERED,
        }[result]
        await broker._observability.finished(
            delivery, outcome, reason=reason, error_type=error_type or None
        )
        if outcome is FinishOutcome.ACKED and acked_ttl == timedelta(0):
            if broker._cluster_mode:
                await broker._redis.hdel(broker._message_index_key(), message_id)
            await metric(broker.metrics, "cleaned_total", 1, queue=queue)
        if broker._inline_maintenance_enabled(queue):
            broker._maintenance.maybe_schedule_background_cleanup(queue)
        return outcome

    async def extend(self, delivery: RedisDelivery, seconds: float | None) -> datetime:
        broker = self._broker
        period = seconds if seconds is not None else delivery._lease_seconds
        if period <= 0:
            raise ValidationError("续租时长必须为正数")
        now = await broker._now()
        until = now + timedelta(seconds=period)
        fields = await broker._redis.hgetall(
            broker._message_key(delivery.message.queue, delivery.message.id)
        )
        if fields.get("expires_at") and float(fields["expires_at"]) > 0:
            until = min(until, _datetime(float(fields["expires_at"])) or until)
        result = int(
            await broker._execute_queue_script(
                delivery.message.queue,
                extend_lease_call(
                    broker,
                    queue=delivery.message.queue,
                    message_id=delivery.message.id,
                    delivery_id=delivery.delivery_id,
                    token=delivery._lease_token,
                    lease_until=_timestamp(until),
                    expired_cleanup_ttl=broker._cleanup_ttl_seconds(
                        delivery.message.queue, MessageStatus.EXPIRED
                    ),
                ),
            )
        )
        if result == -1:
            await broker._emit_maintenance_event(
                delivery.message.queue,
                delivery.message.id,
                "expired",
                MessageStatus.EXPIRED.value,
                reason="expired_during_lease_extension",
                metric_name="expired_total",
            )
            raise LeaseLostError("消息已过期")
        if result != 1:
            raise LeaseLostError("租约已经失效，不能续租")
        return until

    async def recover_uncommitted_pel(
        self, queue: str, *, batch_size: int | None = None
    ) -> int:
        broker = self._broker
        stream = broker._queue_key(queue, "stream")
        limit = broker._maintenance_batch_size if batch_size is None else batch_size
        entries: list[Any] = []
        for attempt in range(2):
            try:
                _, entries, _ = await broker._redis.xautoclaim(
                    stream,
                    broker._group_name(),
                    "taskqx-reclaimer",
                    min_idle_time=broker._pending_recovery_ms,
                    start_id="0-0",
                    count=limit,
                )
                break
            except Exception as exc:
                if attempt == 0 and is_nogroup_error(exc):
                    broker._invalidate_group(queue)
                    await broker._ensure_group(queue)
                    continue
                if is_nogroup_error(exc):
                    return 0
                raise
        if not entries:
            return 0
        entry_pairs = [
            (
                _as_text(entry_id),
                _as_text(fields.get("message_id", fields.get(b"message_id"))),
            )
            for entry_id, fields in entries
        ]
        results = await broker._execute_queue_script(
            queue,
            pel_recover_batch_call(
                broker,
                queue=queue,
                entries=entry_pairs,
            ),
        )
        restored = 0
        for (_, message_id), raw_moved in zip(entry_pairs, results, strict=True):
            moved = int(raw_moved)
            restored += moved
            if moved:
                await broker._emit_maintenance_event(
                    queue,
                    message_id,
                    "pel_recovered",
                    MessageStatus.READY.value,
                    reason="pending entry recovery",
                    metric_name="reclaimed_total",
                )
        return restored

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
        queue = await broker._message_queue(message_id)
        if queue is None:
            return CancelResult(message_id, False, None)
        for attempt_idx in range(2):
            now = await broker._now()
            result = await broker._execute_queue_script(
                queue,
                cancel_message_call(
                    broker,
                    queue=queue,
                    message_id=message_id,
                    now=_timestamp(now),
                    reason=reason or "",
                    cancelled_cleanup_ttl=broker._cleanup_ttl_seconds(
                        queue, MessageStatus.CANCELLED
                    ),
                ),
            )
            flag = int(result[0])
            raw_status = (
                result[1].decode() if isinstance(result[1], bytes) else str(result[1])
            )
            if flag == 1:
                await broker._observability.cancelled(queue, message_id, reason=reason)
                return CancelResult(
                    message_id, True, MessageStatus.CANCELLED, reason=reason
                )
            if not raw_status and attempt_idx == 0:
                next_queue = await broker._message_queue(message_id)
                if next_queue is not None and next_queue != queue:
                    queue = next_queue
                    continue
            status = MessageStatus(raw_status) if raw_status else None
            return CancelResult(message_id, False, status)
        return CancelResult(message_id, False, None)
