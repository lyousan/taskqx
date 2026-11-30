"""Redis-specific implementation of the public DLQ/EQ administration API."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from ..admin import (
    resolve_replay_dedup_mode,
    validate_batch_filters,
    validate_replay_dedup_options,
)
from ..errors import (
    SerializerUnavailableError,
    UnsupportedCapabilityError,
    ValidationError,
)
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
from .redis_calls import (
    delete_audit_batch_call,
    priority_sort_key,
    replay_dead_letter_call,
    replay_expired_call,
)

if TYPE_CHECKING:
    from .redis import RedisBroker


def _as_text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class RedisAdmin:
    """Redis DLQ/EQ 的查询、删除与重放接口。"""

    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

    async def list_dead_letters(self, queue: str) -> list[DeadLetter]:
        result: list[DeadLetter] = []
        for message_id in await self._broker._redis.lrange(
            self._broker._queue_key(queue, "dlq"), 0, -1
        ):
            data = await self._broker._redis.hgetall(
                self._broker._message_key(queue, message_id)
            )
            result.append(
                DeadLetter(
                    self._broker._decode(
                        data["envelope"],
                        data.get("serializer_name"),
                        data.get("serializer_version"),
                    ),
                    int(data["attempt"]),
                    data.get("last_reason"),
                    data.get("dead_source", "reject"),
                    _datetime(float(data.get("failed_at", 0))) or utc_now(),
                    data.get("error_type") or None,
                )
            )
        return result

    async def list_expired(self, queue: str) -> list[ExpiredMessage]:
        result: list[ExpiredMessage] = []
        for message_id in await self._broker._redis.lrange(
            self._broker._queue_key(queue, "eq"), 0, -1
        ):
            data = await self._broker._redis.hgetall(
                self._broker._message_key(queue, message_id)
            )
            result.append(
                ExpiredMessage(
                    self._broker._decode(
                        data["envelope"],
                        data.get("serializer_name"),
                        data.get("serializer_version"),
                    ),
                    MessageStatus(data["status_at_expiry"]),
                    _datetime(float(data["expired_at"])) or utc_now(),
                    int(data.get("attempt", 0)),
                )
            )
        return result

    async def page_dead_letters(
        self, queue: str, *, cursor: str | None = None, limit: int = 100
    ) -> Page[DeadLetter]:
        """Read a bounded newest-first DLQ list page."""

        records, next_cursor, total = await self._page_records(
            queue, "dlq", cursor=cursor, limit=limit
        )
        items = tuple(
            DeadLetter(
                self._broker._decode(
                    data["envelope"],
                    data.get("serializer_name"),
                    data.get("serializer_version"),
                ),
                int(data["attempt"]),
                data.get("last_reason"),
                data.get("dead_source", "reject"),
                _datetime(float(data.get("failed_at", 0))) or utc_now(),
                data.get("error_type") or None,
            )
            for data in records
        )
        return Page(items, next_cursor, total)

    async def page_expired(
        self, queue: str, *, cursor: str | None = None, limit: int = 100
    ) -> Page[ExpiredMessage]:
        """Read a bounded newest-first expired-message list page."""

        records, next_cursor, total = await self._page_records(
            queue, "eq", cursor=cursor, limit=limit
        )
        items = tuple(
            ExpiredMessage(
                self._broker._decode(
                    data["envelope"],
                    data.get("serializer_name"),
                    data.get("serializer_version"),
                ),
                MessageStatus(data["status_at_expiry"]),
                _datetime(float(data["expired_at"])) or utc_now(),
                int(data.get("attempt", 0)),
            )
            for data in records
        )
        return Page(items, next_cursor, total)

    async def _page_records(
        self, queue: str, kind: str, *, cursor: str | None, limit: int
    ) -> tuple[list[Mapping[str, str]], str | None, int]:
        limit = validate_page_limit(limit)
        values = decode_cursor(cursor, size=1)
        offset = 0 if values is None else values[0]
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValidationError("cursor 不属于 Redis 管理列表")
        key = self._broker._queue_key(queue, kind)
        message_ids, total = (
            await self._broker._redis.lrange(key, offset, offset + limit - 1),
            await self._broker._redis.llen(key),
        )
        records = [
            await self._broker._redis.hgetall(self._broker._message_key(queue, message_id))
            for message_id in message_ids
        ]
        next_offset = offset + len(records)
        next_cursor = encode_cursor(next_offset) if next_offset < total else None
        return records, next_cursor, int(total)

    async def delete_dead_letter(self, queue: str, message_id: str) -> bool:
        """Atomically delete one DLQ entry, its message hash, and derived indexes."""
        results = await self._delete_audit_ids(
            queue, (message_id,), status=MessageStatus.DEAD_LETTERED
        )
        return results[0] > 0

    async def delete_expired(self, queue: str, message_id: str) -> bool:
        """Atomically delete one EQ entry, its message hash, and derived indexes."""
        results = await self._delete_audit_ids(
            queue, (message_id,), status=MessageStatus.EXPIRED
        )
        return results[0] > 0

    async def _delete_audit_ids(
        self,
        queue: str,
        message_ids: tuple[str, ...] | list[str],
        *,
        status: MessageStatus,
    ) -> list[int]:
        self._broker._ensure_open()
        self._broker._validate_queue(queue)
        if not message_ids:
            return []
        for message_id in message_ids:
            if not isinstance(message_id, str):
                raise ValidationError("message_id 必须是字符串")
        if any(not message_id for message_id in message_ids):
            if len(message_ids) == 1:
                return [0]
            raise ValidationError("message_id 不能为空")
        results = [
            int(code)
            for code in await self._broker._execute_queue_script(
                queue,
                delete_audit_batch_call(
                    self._broker,
                    queue=queue,
                    status=status,
                    message_ids=message_ids,
                ),
            )
        ]
        if self._broker._cluster_mode:
            index_key = self._broker._message_index_key()
            to_remove = [
                mid
                for mid, code in zip(message_ids, results, strict=True)
                if code == 2
            ]
            for mid, code in zip(message_ids, results, strict=True):
                if code == 3:
                    owner = await self._broker._redis.hget(index_key, mid)
                    if owner is not None and _as_text(owner) == queue:
                        to_remove.append(mid)
            if to_remove:
                await self._broker._redis.hdel(index_key, *to_remove)
        return results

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
        """Preview or permanently purge bounded matching DLQ entries."""
        return await self._purge_audit(
            queue,
            audit_kind="dlq",
            expected_status=MessageStatus.DEAD_LETTERED,
            time_field="failed_at",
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
        """Preview or permanently purge bounded matching EQ entries."""
        return await self._purge_audit(
            queue,
            audit_kind="eq",
            expected_status=MessageStatus.EXPIRED,
            time_field="expired_at",
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
        )

    async def _read_filter_fields(
        self, queue: str, message_id: str, fields: tuple[str, ...]
    ) -> dict[str, str | None]:
        key = self._broker._message_key(queue, message_id)
        hmget = getattr(self._broker._redis, "hmget", None)
        if callable(hmget):
            values = await hmget(key, fields)
            return {
                name: (_as_text(val) if val is not None else None)
                for name, val in zip(fields, values, strict=True)
            }
        raw = await self._broker._redis.hgetall(key)
        return {
            name: (
                _as_text(raw[name])
                if name in raw and raw[name] is not None
                else None
            )
            for name in fields
        }

    async def _select_audit_ids(
        self,
        queue: str,
        *,
        audit_kind: str,
        expected_status: MessageStatus,
        time_field: str,
        error_type: str | None,
        workflow_id: str | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
    ) -> list[str]:
        if error_type is not None and expected_status is not MessageStatus.DEAD_LETTERED:
            return []
        since_ts = _timestamp(since) if since is not None else None
        until_ts = _timestamp(until) if until is not None else None
        audit_key = self._broker._queue_key(queue, audit_kind)
        chunk_size = 100
        offset = 0
        matched: list[str] = []
        seen: set[str] = set()
        query_fields = ("status", "error_type", "workflow_id", time_field)
        while len(matched) < limit:
            raw_ids = await self._broker._redis.lrange(
                audit_key, offset, offset + chunk_size - 1
            )
            if not raw_ids:
                break
            offset += len(raw_ids)
            for raw_id in raw_ids:
                message_id = _as_text(raw_id)
                if message_id in seen:
                    continue
                seen.add(message_id)
                meta = await self._read_filter_fields(queue, message_id, query_fields)
                if meta.get("status") != expected_status.value:
                    continue
                if error_type is not None and (meta.get("error_type") or None) != error_type:
                    continue
                if workflow_id is not None and (meta.get("workflow_id") or None) != workflow_id:
                    continue
                if since_ts is not None or until_ts is not None:
                    raw_time = meta.get(time_field)
                    ts = float(raw_time) if raw_time not in (None, "") else 0.0
                    if since_ts is not None and ts < since_ts:
                        continue
                    if until_ts is not None and ts > until_ts:
                        continue
                matched.append(message_id)
                if len(matched) >= limit:
                    break
            if len(raw_ids) < chunk_size:
                break
        return matched

    async def _purge_audit(
        self,
        queue: str,
        *,
        audit_kind: str,
        expected_status: MessageStatus,
        time_field: str,
        error_type: str | None,
        workflow_id: str | None,
        since: datetime | None,
        until: datetime | None,
        limit: int,
        dry_run: bool,
    ) -> AdminBatchResult:
        self._broker._ensure_open()
        self._broker._validate_queue(queue)
        limit = validate_batch_filters(
            error_type=error_type,
            workflow_id=workflow_id,
            since=since,
            until=until,
            limit=limit,
            dry_run=dry_run,
        )
        matched = await self._select_audit_ids(
            queue,
            audit_kind=audit_kind,
            expected_status=expected_status,
            time_field=time_field,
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
        chunk_size = 100
        for start in range(0, len(matched), chunk_size):
            batch = matched[start : start + chunk_size]
            codes = await self._delete_audit_ids(queue, batch, status=expected_status)
            for mid, code in zip(batch, codes, strict=True):
                if code > 0:
                    processed += 1
                else:
                    skipped += 1
                    errors.append(f"{mid}: ValidationError: 未找到指定审计记录")
        return AdminBatchResult(
            queue=queue,
            dry_run=False,
            matched=len(matched),
            processed=processed,
            skipped=skipped,
            errors=tuple(errors),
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
        """Preview or replay bounded matching DLQ entries."""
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
            audit_kind="dlq",
            expected_status=MessageStatus.DEAD_LETTERED,
            time_field="failed_at",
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
        """Preview or replay bounded matching EQ entries."""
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
            audit_kind="eq",
            expected_status=MessageStatus.EXPIRED,
            time_field="expired_at",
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
        audit_kind: str,
        expected_status: MessageStatus,
        time_field: str,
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
        self._broker._ensure_open()
        self._broker._validate_queue(queue)
        if target_queue is not None:
            self._broker._validate_queue(target_queue)
        if (
            self._broker._cluster_mode
            and target_queue is not None
            and target_queue != queue
        ):
            raise UnsupportedCapabilityError(
                "Cluster 模式下批量 replay 不支持跨队列目标 target_queue"
            )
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
        matched = await self._select_audit_ids(
            queue,
            audit_kind=audit_kind,
            expected_status=expected_status,
            time_field=time_field,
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
            except (
                ValidationError,
                SerializerUnavailableError,
                UnsupportedCapabilityError,
            ) as exc:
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
        """Permanently remove a queue and every Redis key it owns.

        Queue-owned dedup keys are discovered from the queue-scoped
        ``dedup-index`` ZSet rather than scanning namespace-wide ``dedup:*``
        keys; any unindexed legacy dedup keys expire naturally via Redis TTL.
        """

        self._broker._validate_queue(queue)
        chunk_size = 500
        message_ids = await self._scan_queue_message_ids(queue, chunk_size=chunk_size)
        dedup_keys = await self._collect_owned_dedup_keys(
            queue, message_ids, chunk_size=chunk_size
        )
        queue_keys = [
            self._broker._queue_key(queue, kind)
            for kind in (
                "stream",
                "ready",
                "priority",
                "leases",
                "delayed",
                "expiry",
                "dlq",
                "eq",
                "stats",
                "retention",
                "cleanup:acked",
                "cleanup:expired",
                "cleanup:dead_lettered",
                "cleanup:cancelled",
                "serializers",
                "dedup-index",
                "meta",
                "ratelimit",
            )
        ]
        keys = [
            *queue_keys,
            *(
                self._broker._message_key(queue, message_id)
                for message_id in message_ids
            ),
            *dedup_keys,
        ]
        for start in range(0, len(keys), chunk_size):
            batch = keys[start : start + chunk_size]
            try:
                await self._broker._redis.unlink(*batch)
            except Exception as exc:
                if "CROSSSLOT" not in str(exc).upper():
                    raise
                for key in batch:
                    await self._broker._redis.unlink(key)
        await self._broker._redis.srem(self._broker._queue_catalog_key(), queue)
        self._broker._invalidate_group(queue)
        if message_ids:
            ids = list(message_ids)
            for start in range(0, len(ids), chunk_size):
                await self._broker._redis.hdel(
                    self._broker._message_index_key(),
                    *ids[start : start + chunk_size],
                )
        return len(message_ids)

    async def pause_queue(self, queue: str) -> None:
        """持久化暂停指定队列消费。"""
        await self._broker.pause_queue(queue)

    async def resume_queue(self, queue: str) -> None:
        """恢复已暂停队列的消费。"""
        await self._broker.resume_queue(queue)

    async def is_queue_paused(self, queue: str) -> bool:
        """查询队列当前是否处于暂停状态。"""
        return await self._broker.is_queue_paused(queue)

    async def _scan_queue_message_ids(
        self, queue: str, *, chunk_size: int
    ) -> set[str]:
        pattern = self._broker._message_key_pattern(queue)
        scan = getattr(self._broker._redis, "scan", None)
        if not callable(scan):
            return {
                _as_text(raw_key).rsplit(":", 1)[-1]
                async for raw_key in self._broker._redis.scan_iter(match=pattern)
            }
        cursor: Any = 0
        message_ids: set[str] = set()
        while True:
            cursor, batch = await scan(cursor=cursor, match=pattern, count=chunk_size)
            for raw_key in batch:
                message_ids.add(_as_text(raw_key).rsplit(":", 1)[-1])
            if isinstance(cursor, Mapping):
                # RedisCluster.scan returns {node: int_cursor}; delegate full walk to scan_iter.
                if any(val != 0 for val in cursor.values()):
                    async for raw_key in self._broker._redis.scan_iter(match=pattern):
                        message_ids.add(_as_text(raw_key).rsplit(":", 1)[-1])
                break
            if cursor == 0:
                break
        return message_ids

    async def _collect_owned_dedup_keys(
        self, queue: str, message_ids: set[str], *, chunk_size: int
    ) -> list[str]:
        if not message_ids:
            return []
        dedup_index = self._broker._queue_key(queue, "dedup-index")
        zrange = getattr(self._broker._redis, "zrange", None)
        if not callable(zrange):
            return []
        zremrangebyscore = getattr(self._broker._redis, "zremrangebyscore", None)
        if callable(zremrangebyscore):
            now_ts = _timestamp(await self._broker._now())
            await zremrangebyscore(dedup_index, "-inf", now_ts - 1.0)
        dedup_keys: list[str] = []
        offset = 0
        mget = getattr(self._broker._redis, "mget", None)
        while True:
            candidates = [
                _as_text(raw)
                for raw in await zrange(dedup_index, offset, offset + chunk_size - 1)
            ]
            if not candidates:
                break
            if callable(mget):
                try:
                    values = await mget(candidates)
                except Exception as exc:
                    if "CROSSSLOT" not in str(exc).upper():
                        raise
                    values = [
                        await self._broker._redis.get(key) for key in candidates
                    ]
            else:
                values = [await self._broker._redis.get(key) for key in candidates]
            for key, raw_owner in zip(candidates, values, strict=True):
                if raw_owner is not None and _as_text(raw_owner) in message_ids:
                    dedup_keys.append(key)
            if len(candidates) < chunk_size:
                break
            offset += chunk_size
        return dedup_keys

    def _replay_dedup(
        self,
        message: TaskMessage,
        *,
        source_queue: str,
        reuse_dedup: bool,
        dedup_scope: str | None,
        dedup_key: str | None,
        dedup_ttl: timedelta | None,
    ) -> tuple[TaskMessage, str, str, int, bool]:
        has_override = (
            dedup_scope is not None or dedup_key is not None or dedup_ttl is not None
        )
        old_key = (
            self._broker._dedup_key(
                message.dedup_scope, message.dedup_key, queue=source_queue
            )
            if message.dedup_key is not None and message.dedup_scope is not None
            else ""
        )
        if reuse_dedup and has_override:
            raise ValidationError("reuse_dedup=True 时不能同时指定新的 dedup 参数")
        if reuse_dedup:
            return message, old_key, "", 0, True
        if (dedup_scope is None) != (dedup_key is None):
            raise ValidationError("dedup_scope 与 dedup_key 必须同时提供")
        if dedup_key is None:
            return (
                replace(message, dedup_scope=None, dedup_key=None),
                old_key,
                "",
                0,
                False,
            )
        ttl = self._broker._default_dedup_ttl if dedup_ttl is None else dedup_ttl
        if ttl is None or ttl.total_seconds() <= 0:
            raise ValidationError("替换 dedup 时必须提供正数 dedup_ttl 或配置默认值")
        assert dedup_scope is not None
        return (
            replace(message, dedup_scope=dedup_scope, dedup_key=dedup_key),
            old_key,
            self._broker._dedup_key(dedup_scope, dedup_key, queue=message.queue),
            int(ttl.total_seconds() * 1000),
            False,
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
        mode = resolve_replay_dedup_mode(
            dedup_mode=dedup_mode,
            reuse_dedup=reuse_dedup,
            has_replacement=dedup_scope is not None
            or dedup_key is not None
            or dedup_ttl is not None,
        )
        if (
            self._broker._cluster_mode
            and target_queue is not None
            and target_queue != queue
        ):
            raise UnsupportedCapabilityError(
                "Cluster 模式下 replay_dead_letter 不支持跨队列目标 target_queue"
            )
        data = await self._broker._redis.hgetall(
            self._broker._message_key(queue, message_id)
        )
        if not data:
            raise ValidationError("未找到指定死信")
        resolved_target = target_queue or data["queue"]
        if self._broker._cluster_mode and resolved_target != queue:
            raise UnsupportedCapabilityError(
                "Cluster 模式下 replay_dead_letter 不支持跨队列目标 target_queue"
            )
        message = self._broker._reconstruct_replay_message(
            self._broker._decode(
                data["envelope"],
                data.get("serializer_name"),
                data.get("serializer_version"),
            ),
            queue=resolved_target,
            payload=payload
            if replace_payload or payload is not None
            else PAYLOAD_UNSET,
            payload_type=payload_type,
            metadata=metadata,
        )
        message, old_key, new_key, ttl, keep = self._replay_dedup(
            message,
            source_queue=queue,
            reuse_dedup=mode == "keep",
            dedup_scope=dedup_scope,
            dedup_key=dedup_key,
            dedup_ttl=dedup_ttl,
        )
        await self._broker._ensure_group(message.queue)
        now_ts = _timestamp(await self._broker._now())
        result = int(
            await self._broker._execute_queue_script(
                message.queue,
                replay_dead_letter_call(
                    self._broker,
                    source_queue=queue,
                    target_queue=message.queue,
                    message_id=message_id,
                    envelope=self._broker._encode(message),
                    attempt="0" if reset_attempt else data["attempt"],
                    expires_at=_timestamp(message.expires_at)
                    if message.expires_at
                    else 0,
                    now=now_ts,
                    old_dedup_key=old_key,
                    new_dedup_key=new_key,
                    keep=keep,
                    replacement_ttl=ttl,
                    priority=message.priority,
                    prio_sort_key=priority_sort_key(
                        message.priority, message.created_at
                    ),
                ),
            )
        )
        self._ensure_replayed(result, "未找到指定死信")
        await self._sync_replay_indexes(
            source_queue=queue,
            target_queue=message.queue,
            message_id=message_id,
            data=data,
            now_ts=now_ts,
            old_key=old_key,
            new_key=new_key,
            keep=keep,
            ttl_ms=ttl,
        )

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
        mode = resolve_replay_dedup_mode(
            dedup_mode=dedup_mode,
            reuse_dedup=reuse_dedup,
            has_replacement=dedup_scope is not None
            or dedup_key is not None
            or dedup_ttl is not None,
        )
        if (
            self._broker._cluster_mode
            and target_queue is not None
            and target_queue != queue
        ):
            raise UnsupportedCapabilityError(
                "Cluster 模式下 replay_expired 不支持跨队列目标 target_queue"
            )
        data = await self._broker._redis.hgetall(
            self._broker._message_key(queue, message_id)
        )
        if not data:
            raise ValidationError("未找到指定过期消息")
        resolved_target = target_queue or data["queue"]
        if self._broker._cluster_mode and resolved_target != queue:
            raise UnsupportedCapabilityError(
                "Cluster 模式下 replay_expired 不支持跨队列目标 target_queue"
            )
        message = self._broker._reconstruct_replay_message(
            self._broker._decode(
                data["envelope"],
                data.get("serializer_name"),
                data.get("serializer_version"),
            ),
            queue=resolved_target,
            expires_at=expires_at,
        )
        message, old_key, new_key, ttl, keep = self._replay_dedup(
            message,
            source_queue=queue,
            reuse_dedup=mode == "keep",
            dedup_scope=dedup_scope,
            dedup_key=dedup_key,
            dedup_ttl=dedup_ttl,
        )
        await self._broker._ensure_group(message.queue)
        now_ts = _timestamp(await self._broker._now())
        result = int(
            await self._broker._execute_queue_script(
                message.queue,
                replay_expired_call(
                    self._broker,
                    source_queue=queue,
                    target_queue=message.queue,
                    message_id=message_id,
                    envelope=self._broker._encode(message),
                    expires_at=_timestamp(expires_at) if expires_at else 0,
                    now=now_ts,
                    old_dedup_key=old_key,
                    new_dedup_key=new_key,
                    keep=keep,
                    replacement_ttl=ttl,
                    priority=message.priority,
                    prio_sort_key=priority_sort_key(
                        message.priority, message.created_at
                    ),
                ),
            )
        )
        self._ensure_replayed(result, "未找到指定过期消息")
        await self._sync_replay_indexes(
            source_queue=queue,
            target_queue=message.queue,
            message_id=message_id,
            data=data,
            now_ts=now_ts,
            old_key=old_key,
            new_key=new_key,
            keep=keep,
            ttl_ms=ttl,
        )

    async def _sync_replay_indexes(
        self,
        *,
        source_queue: str,
        target_queue: str,
        message_id: str,
        data: Mapping[str, str],
        now_ts: float,
        old_key: str,
        new_key: str,
        keep: bool,
        ttl_ms: int,
    ) -> None:
        if self._broker._cluster_mode:
            await self._broker._redis.hset(
                self._broker._message_index_key(), message_id, target_queue
            )
        raw_name = data.get("serializer_name")
        raw_version = data.get("serializer_version")
        if raw_name and raw_version:
            await self._broker._record_serializer_identity(
                target_queue, raw_name, raw_version
            )
        if not keep:
            if old_key:
                await self._broker._redis.zrem(
                    self._broker._queue_key(source_queue, "dedup-index"), old_key
                )
            if new_key and ttl_ms > 0:
                await self._broker._record_queue_dedup(
                    target_queue, new_key, now_ts + ttl_ms / 1000.0
                )
        elif old_key and source_queue != target_queue:
            pttl = await self._broker._redis.pttl(old_key)
            if pttl > 0:
                await self._broker._record_queue_dedup(
                    target_queue, old_key, now_ts + pttl / 1000.0
                )
            await self._broker._redis.zrem(
                self._broker._queue_key(source_queue, "dedup-index"), old_key
            )

    @staticmethod
    def _ensure_replayed(result: int, missing_message: str) -> None:
        if result == -1:
            raise ValidationError("新的 dedup key 已关联到其他消息")
        if result == 0:
            raise ValidationError(missing_message)
