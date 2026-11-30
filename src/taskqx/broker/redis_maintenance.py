"""Redis delayed, expiry, lease-reclaim, PEL-recovery, and auto-cleanup maintenance."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any

from ..errors import BrokerClosedError, ValidationError
from ..observability import metric
from ..types import MessageStatus
from ._time import timestamp as _timestamp
from .redis_calls import (
    cleanup_acked_call,
    cleanup_terminal_call,
    due_delayed_call,
    expire_call,
    reclaim_lease_call,
)

if TYPE_CHECKING:
    from .redis import RedisBroker

logger = logging.getLogger(__name__)


def _as_text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class RedisMaintenance:
    """Run committed Redis maintenance transitions and delegate their observation."""

    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker
        self._last_inline_cleanup: dict[str, float] = {}
        self._cleanup_tasks: dict[str, asyncio.Task[None]] = {}

    async def close(self) -> None:
        """Cancel and await any pending background cleanup tasks."""
        tasks = [task for task in self._cleanup_tasks.values() if not task.done()]
        self._cleanup_tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def maybe_schedule_background_cleanup(self, queue: str) -> bool:
        """Schedule at most one non-blocking background cleanup pass per interval."""
        broker = self._broker
        if broker._closed:
            return False
        existing = self._cleanup_tasks.get(queue)
        if existing is not None and not existing.done():
            return False
        config = broker._auto_cleanup(queue)
        now_mono = time.monotonic()
        last_run = self._last_inline_cleanup.get(queue)
        if (
            last_run is not None
            and now_mono - last_run < config.interval.total_seconds()
        ):
            return False
        self._last_inline_cleanup[queue] = now_mono
        self._cleanup_tasks[queue] = asyncio.create_task(
            self._run_background_cleanup(queue), name=f"taskqx:cleanup:{queue}"
        )
        return True

    async def _run_background_cleanup(self, queue: str) -> None:
        try:
            if self._broker._closed:
                return
            config = self._broker._auto_cleanup(queue)
            await self.cleanup(queue, limit=config.batch_size)
            now = await self._broker._now()
            await self._prune_retention(
                queue, now=_timestamp(now), limit=config.batch_size
            )
        except BrokerClosedError:
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "taskqx background cleanup failed",
                extra={"queue": queue, "namespace": self._broker._namespace},
            )
        finally:
            current = asyncio.current_task()
            if self._cleanup_tasks.get(queue) is current:
                self._cleanup_tasks.pop(queue, None)

    async def _prune_retention(
        self, queue: str, *, now: float, limit: int | None = None
    ) -> int:
        broker = self._broker
        zrange_kwargs: dict[str, Any] = {}
        if limit is not None:
            zrange_kwargs["start"] = 0
            zrange_kwargs["num"] = limit
        pruned = 0
        for raw_id in await broker._redis.zrangebyscore(
            broker._queue_key(queue, "retention"), "-inf", now, **zrange_kwargs
        ):
            pruned += int(
                await cleanup_acked_call(
                    broker,
                    queue=queue,
                    message_id=_as_text(raw_id),
                    now=now,
                ).execute(broker._redis)
            )
        return pruned

    async def cleanup(
        self, queue: str | None = None, *, limit: int | None = None
    ) -> int:
        """Delete due terminal messages in bounded Lua batches."""
        broker = self._broker
        broker._ensure_open()
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or limit < 1
        ):
            raise ValidationError("limit 必须为正整数或 None")
        if queue is None:
            total = 0
            remaining = limit
            for item_queue in await broker._scheduler_queues():
                if remaining is not None and remaining <= 0:
                    break
                cleaned = await self.cleanup(item_queue, limit=remaining)
                total += cleaned
                if remaining is not None:
                    remaining -= cleaned
            return total
        broker._validate_queue(queue)
        config = broker._auto_cleanup(queue)
        if not config.statuses:
            return 0
        now = _timestamp(await broker._now())
        remaining = config.batch_size if limit is None else limit
        total_cleaned = 0
        for status in (
            MessageStatus.ACKED,
            MessageStatus.EXPIRED,
            MessageStatus.DEAD_LETTERED,
            MessageStatus.CANCELLED,
        ):
            if status not in config.statuses:
                continue
            while remaining > 0:
                chunk = min(config.batch_size, remaining)
                message_ids = [
                    _as_text(raw_id)
                    for raw_id in await broker._redis.zrangebyscore(
                        broker._queue_key(queue, f"cleanup:{status.value}"),
                        "-inf",
                        now,
                        start=0,
                        num=chunk,
                    )
                ]
                if not message_ids:
                    break
                cleaned = int(
                    await cleanup_terminal_call(
                        broker,
                        queue=queue,
                        status=status,
                        message_ids=message_ids,
                        now=now,
                    ).execute(broker._redis)
                )
                total_cleaned += cleaned
                remaining -= cleaned
                if cleaned == 0 or len(message_ids) < chunk:
                    break
        if total_cleaned > 0:
            await metric(broker.metrics, "cleaned_total", total_cleaned, queue=queue)
        return total_cleaned

    async def run(self, queue: str | None = None, *, inline: bool = False) -> int:
        if queue is None:
            return 0
        broker = self._broker
        await broker._ensure_group(queue)
        now = await broker._now()
        expired_ttl = broker._cleanup_ttl_seconds(queue, MessageStatus.EXPIRED)
        dlq_ttl = broker._cleanup_ttl_seconds(queue, MessageStatus.DEAD_LETTERED)
        reclaimed = await broker._recover_uncommitted_pel(queue)
        for message_id in await broker._redis.zrangebyscore(
            broker._queue_key(queue, "delayed"), "-inf", _timestamp(now)
        ):
            moved = int(
                await due_delayed_call(
                    broker,
                    queue=queue,
                    message_id=message_id,
                    now=_timestamp(now),
                    expired_cleanup_ttl=expired_ttl,
                ).execute(broker._redis)
            )
            reclaimed += int(bool(moved))
            if moved == 1:
                await broker._emit_maintenance_event(
                    queue, message_id, "due", MessageStatus.READY.value
                )
            elif moved == 2:
                await broker._emit_maintenance_event(
                    queue,
                    message_id,
                    "expired",
                    MessageStatus.EXPIRED.value,
                    reason="expired_from:delayed",
                    metric_name="expired_total",
                )
        for message_id in await broker._redis.zrangebyscore(
            broker._queue_key(queue, "expiry"), "-inf", _timestamp(now)
        ):
            moved = int(
                await expire_call(
                    broker,
                    queue=queue,
                    message_id=message_id,
                    now=_timestamp(now),
                    expired_cleanup_ttl=expired_ttl,
                ).execute(broker._redis)
            )
            if moved:
                await broker._emit_maintenance_event(
                    queue,
                    message_id,
                    "expired",
                    MessageStatus.EXPIRED.value,
                    reason="expired_by_maintenance",
                    metric_name="expired_total",
                )
        for message_id in await broker._redis.zrangebyscore(
            broker._queue_key(queue, "leases"), "-inf", _timestamp(now)
        ):
            result = int(
                await reclaim_lease_call(
                    broker,
                    queue=queue,
                    message_id=message_id,
                    now=_timestamp(now),
                    expired_cleanup_ttl=expired_ttl,
                    dead_lettered_cleanup_ttl=dlq_ttl,
                ).execute(broker._redis)
            )
            reclaimed += int(bool(result))
            transitions = {
                1: ("reclaimed", MessageStatus.READY.value, "reclaimed_total"),
                2: (
                    "dead_lettered",
                    MessageStatus.DEAD_LETTERED.value,
                    "dead_lettered_total",
                ),
                3: ("expired", MessageStatus.EXPIRED.value, "expired_total"),
            }
            if result in transitions:
                name, status, metric_name = transitions[result]
                reason = "expired_from:leased" if result == 3 else "lease_timeout"
                await broker._emit_maintenance_event(
                    queue, message_id, name, status, reason=reason, metric_name=metric_name
                )
        if inline:
            self.maybe_schedule_background_cleanup(queue)
            return reclaimed
        config = broker._auto_cleanup(queue)
        reclaimed += await self.cleanup(queue, limit=config.batch_size)
        reclaimed += await self._prune_retention(
            queue, now=_timestamp(now), limit=config.batch_size
        )
        return reclaimed
