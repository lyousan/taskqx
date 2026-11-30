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
    cleanup_acked_batch_call,
    cleanup_terminal_call,
    due_delayed_batch_call,
    expire_batch_call,
    reclaim_lease_batch_call,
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
        self._last_inline_maintenance: dict[tuple[str, str], float] = {}
        self._cleanup_tasks: dict[str, asyncio.Task[None]] = {}

    def should_run_inline_maintenance(self, queue: str) -> bool:
        """Return True when inline claim-path maintenance is enabled and due for ``queue``."""
        if not self._broker._inline_maintenance_enabled(queue):
            return False
        interval = self._broker._inline_maintenance_interval(queue)
        if interval <= 0:
            return True
        last_run = self._last_inline_maintenance.get((self._broker._namespace, queue))
        if last_run is None:
            return True
        return (time.monotonic() - last_run) >= interval

    def seconds_until_inline_maintenance(self, queue: str) -> float:
        """Return monotonic seconds remaining until the next inline maintenance pass."""
        if not self._broker._inline_maintenance_enabled(queue):
            return self._broker._blocking_read_timeout_seconds
        interval = self._broker._inline_maintenance_interval(queue)
        if interval <= 0:
            return 0.0
        last_run = self._last_inline_maintenance.get((self._broker._namespace, queue))
        if last_run is None:
            return 0.0
        return max(0.0, interval - (time.monotonic() - last_run))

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
        message_ids = [
            _as_text(raw_id)
            for raw_id in await broker._redis.zrangebyscore(
                broker._queue_key(queue, "retention"), "-inf", now, **zrange_kwargs
            )
        ]
        if not message_ids:
            return 0
        return int(
            await broker._execute_queue_script(
                queue,
                cleanup_acked_batch_call(
                    broker,
                    queue=queue,
                    message_ids=message_ids,
                    now=now,
                ),
            )
        )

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
        now = _timestamp(await broker._now())
        zremrangebyscore = getattr(broker._redis, "zremrangebyscore", None)
        if callable(zremrangebyscore):
            await zremrangebyscore(
                broker._queue_key(queue, "dedup-index"), "-inf", now
            )
        if not config.statuses:
            return 0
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
                    await broker._execute_queue_script(
                        queue,
                        cleanup_terminal_call(
                            broker,
                            queue=queue,
                            status=status,
                            message_ids=message_ids,
                            now=now,
                        ),
                    )
                )
                if broker._cluster_mode and cleaned > 0:
                    await self._remove_cleaned_from_message_index(
                        queue, message_ids, cleaned=cleaned
                    )
                total_cleaned += cleaned
                remaining -= cleaned
                if cleaned == 0 or len(message_ids) < chunk:
                    break
        if total_cleaned > 0:
            await metric(broker.metrics, "cleaned_total", total_cleaned, queue=queue)
        return total_cleaned

    async def _remove_cleaned_from_message_index(
        self, queue: str, message_ids: list[str], *, cleaned: int
    ) -> None:
        """Two-step global index cleanup in Cluster mode after atomic terminal deletion."""
        broker = self._broker
        if cleaned >= len(message_ids):
            removed = list(message_ids)
        else:
            removed = [
                mid
                for mid in message_ids
                if not await broker._redis.exists(broker._message_key(queue, mid))
            ]
        if removed:
            await broker._redis.hdel(broker._message_index_key(), *removed)

    async def _due_ids(
        self, queue: str, kind: str, *, now: float, limit: int
    ) -> list[str]:
        return [
            _as_text(raw_id)
            for raw_id in await self._broker._redis.zrangebyscore(
                self._broker._queue_key(queue, kind),
                "-inf",
                now,
                start=0,
                num=limit,
            )
        ]

    async def _emit_batch_transitions(
        self,
        queue: str,
        message_ids: list[str],
        results: Any,
        transitions: dict[int, tuple[str, str, str | None, str | None]],
    ) -> int:
        transitioned = 0
        for message_id, raw_code in zip(message_ids, results, strict=True):
            code = int(raw_code)
            transitioned += int(bool(code))
            spec = transitions.get(code)
            if spec is not None:
                name, status, reason, metric_name = spec
                await self._broker._emit_maintenance_event(
                    queue,
                    message_id,
                    name,
                    status,
                    reason=reason,
                    metric_name=metric_name,
                )
        return transitioned

    async def run(
        self,
        queue: str | None = None,
        *,
        inline: bool = False,
        batch_size: int | None = None,
    ) -> int:
        if batch_size is not None and (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size < 1
        ):
            raise ValidationError("batch_size 必须为正整数或 None")
        if queue is None:
            return 0
        broker = self._broker
        effective_batch = (
            broker._maintenance_batch_size if batch_size is None else batch_size
        )
        await broker._ensure_group(queue)
        now = await broker._now()
        now_ts = _timestamp(now)
        expired_ttl = broker._cleanup_ttl_seconds(queue, MessageStatus.EXPIRED)
        dlq_ttl = broker._cleanup_ttl_seconds(queue, MessageStatus.DEAD_LETTERED)
        reclaimed = await broker._recover_uncommitted_pel(
            queue, batch_size=effective_batch
        )

        delayed_ids = await self._due_ids(
            queue, "delayed", now=now_ts, limit=effective_batch
        )
        if delayed_ids:
            results = await broker._execute_queue_script(
                queue,
                due_delayed_batch_call(
                    broker,
                    queue=queue,
                    message_ids=delayed_ids,
                    now=now_ts,
                    expired_cleanup_ttl=expired_ttl,
                ),
            )
            reclaimed += await self._emit_batch_transitions(
                queue,
                delayed_ids,
                results,
                {
                    1: ("due", MessageStatus.READY.value, None, None),
                    2: (
                        "expired",
                        MessageStatus.EXPIRED.value,
                        "expired_from:delayed",
                        "expired_total",
                    ),
                },
            )

        expiry_ids = await self._due_ids(
            queue, "expiry", now=now_ts, limit=effective_batch
        )
        if expiry_ids:
            results = await broker._execute_queue_script(
                queue,
                expire_batch_call(
                    broker,
                    queue=queue,
                    message_ids=expiry_ids,
                    now=now_ts,
                    expired_cleanup_ttl=expired_ttl,
                ),
            )
            reclaimed += await self._emit_batch_transitions(
                queue,
                expiry_ids,
                results,
                {
                    1: (
                        "expired",
                        MessageStatus.EXPIRED.value,
                        "expired_by_maintenance",
                        "expired_total",
                    ),
                },
            )

        lease_ids = await self._due_ids(
            queue, "leases", now=now_ts, limit=effective_batch
        )
        if lease_ids:
            results = await broker._execute_queue_script(
                queue,
                reclaim_lease_batch_call(
                    broker,
                    queue=queue,
                    message_ids=lease_ids,
                    now=now_ts,
                    expired_cleanup_ttl=expired_ttl,
                    dead_lettered_cleanup_ttl=dlq_ttl,
                ),
            )
            reclaimed += await self._emit_batch_transitions(
                queue,
                lease_ids,
                results,
                {
                    1: (
                        "reclaimed",
                        MessageStatus.READY.value,
                        "lease_timeout",
                        "reclaimed_total",
                    ),
                    2: (
                        "dead_lettered",
                        MessageStatus.DEAD_LETTERED.value,
                        "lease_timeout",
                        "dead_lettered_total",
                    ),
                    3: (
                        "expired",
                        MessageStatus.EXPIRED.value,
                        "expired_from:leased",
                        "expired_total",
                    ),
                },
            )

        if inline:
            self._last_inline_maintenance[(broker._namespace, queue)] = time.monotonic()
            self.maybe_schedule_background_cleanup(queue)
            return reclaimed
        config = broker._auto_cleanup(queue)
        reclaimed += await self.cleanup(
            queue, limit=min(config.batch_size, effective_batch)
        )
        reclaimed += await self._prune_retention(
            queue, now=now_ts, limit=min(config.batch_size, effective_batch)
        )
        self._last_inline_maintenance[(broker._namespace, queue)] = time.monotonic()
        return reclaimed
