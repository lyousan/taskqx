"""Resumable, conflict-checked Redis keyspace migration (v1/v2 -> v2/v3)."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from ..consistency import ConsistencyIssue, KeyspaceMigrationReport
from ..errors import ValidationError

if TYPE_CHECKING:
    from .redis import RedisBroker

_QUEUE_KINDS = (
    "cleanup:dead_lettered",
    "cleanup:cancelled",
    "cleanup:expired",
    "cleanup:acked",
    "dedup-index",
    "serializers",
    "retention",
    "delayed",
    "leases",
    "expiry",
    "stream",
    "ready",
    "priority",
    "ratelimit",
    "stats",
    "meta",
    "dlq",
    "eq",
)


def _as_text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _normalize_hash(fields: dict[Any, Any]) -> dict[str, str]:
    return {_as_text(k): _as_text(v) for k, v in fields.items()}


def _target_message_key(ns: str, queue: str, message_id: str, *, version: str) -> str:
    if version == "3":
        return f"{{{ns}:queue:{queue}}}:message:{message_id}"
    return f"{ns}:queue:{queue}:message:{message_id}"


def _target_queue_key(ns: str, queue: str, kind: str, *, version: str) -> str:
    if version == "3":
        return f"{{{ns}:queue:{queue}}}:{kind}"
    return f"{ns}:queue:{queue}:{kind}"


def _target_dedup_key(ns: str, queue: str, old_key: str) -> str:
    prefix = f"{ns}:dedup:"
    if old_key.startswith(prefix):
        return f"{{{ns}:queue:{queue}}}:dedup:{old_key[len(prefix) :]}"
    return old_key


async def _safe_xinfo_groups(redis: Any, key: str) -> list[tuple[str, str]]:
    xinfo_groups = getattr(redis, "xinfo_groups", None)
    if not callable(xinfo_groups):
        return []
    try:
        groups = await xinfo_groups(key)
    except Exception:  # noqa: BLE001 - stream may not exist or mock lacks xinfo_groups
        return []
    return sorted(
        (
            _as_text(group.get("name", group.get(b"name", ""))),
            _as_text(
                group.get("last-delivered-id", group.get(b"last-delivered-id", ""))
            ),
        )
        for group in groups
    )


async def _snapshot_queue_key(redis: Any, key: str, kind: str) -> Any:
    if kind == "stream":
        entries = [
            (_as_text(eid), _normalize_hash(fields))
            for eid, fields in await redis.xrange(key, "-", "+")
        ]
        groups = await _safe_xinfo_groups(redis, key)
        return ("stream", entries, groups)
    if kind in {"stats", "meta", "ratelimit"}:
        return ("hash", _normalize_hash(await redis.hgetall(key)))
    if kind in {"dlq", "eq"}:
        return ("list", [_as_text(item) for item in await redis.lrange(key, 0, -1)])
    if kind == "serializers":
        return ("set", sorted(_as_text(item) for item in await redis.smembers(key)))
    return (
        "zset",
        sorted(
            (_as_text(member), float(score))
            for member, score in await redis.zrange(key, 0, -1, withscores=True)
        ),
    )


async def _copy_key(
    redis: Any, source_key: str, target_key: str, kind: str
) -> None:
    dump = getattr(redis, "dump", None)
    restore = getattr(redis, "restore", None)
    pttl_fn = getattr(redis, "pttl", None)
    ttl_ms = int(await pttl_fn(source_key)) if callable(pttl_fn) else -1
    if callable(dump) and callable(restore):
        payload = await dump(source_key)
        if payload is not None:
            await restore(target_key, max(ttl_ms, 0), payload)
            return
    if kind in {"stats", "meta", "ratelimit"}:
        fields = _normalize_hash(await redis.hgetall(source_key))
        if fields:
            await redis.hset(target_key, mapping=fields)
    elif kind in {"dlq", "eq"}:
        values = [_as_text(v) for v in await redis.lrange(source_key, 0, -1)]
        if values:
            await redis.rpush(target_key, *values)
    elif kind == "serializers":
        members = [_as_text(v) for v in await redis.smembers(source_key)]
        if members:
            await redis.sadd(target_key, *members)
    elif kind == "stream":
        entries = await redis.xrange(source_key, "-", "+")
        for entry_id, fields in entries:
            await redis.xadd(target_key, _normalize_hash(fields), id=_as_text(entry_id))
        for group_name, last_id in await _safe_xinfo_groups(redis, source_key):
            try:
                await redis.xgroup_create(
                    target_key, group_name, id=last_id or "0", mkstream=True
                )
            except Exception as exc:
                if "BUSYGROUP" not in str(exc):
                    raise
    else:
        pairs = await redis.zrange(source_key, 0, -1, withscores=True)
        if pairs:
            await redis.zadd(
                target_key, {_as_text(member): float(score) for member, score in pairs}
            )
    if ttl_ms > 0:
        await redis.pexpire(target_key, ttl_ms)


async def migrate_redis_keyspace(
    broker: RedisBroker,
    *,
    dry_run: bool = True,
    target_version: str | None = None,
) -> KeyspaceMigrationReport:
    """Explicit, conflict-checked, and resumable Redis keyspace migration."""
    broker._ensure_open()
    resolved_target = (
        broker._keyspace_version if target_version is None else target_version
    )
    if resolved_target not in {"2", "3"}:
        raise ValidationError("target_version 必须是 '2' 或 '3'")
    await broker._redis.ping()
    if not dry_run:
        await broker._redis.setnx(broker._schema_key(), "1")

    if resolved_target == "2":
        return await _migrate_to_v2(broker, dry_run=dry_run)
    return await _migrate_to_v3(broker, dry_run=dry_run)


async def _migrate_to_v2(
    broker: RedisBroker, *, dry_run: bool
) -> KeyspaceMigrationReport:
    ns = broker._namespace
    migrated: list[str] = []
    resumed: list[str] = []
    migrated_keys: list[str] = []
    resumed_keys: list[str] = []
    conflicts: list[ConsistencyIssue] = []

    async for raw_key in broker._redis.scan_iter(match=f"{ns}:message:*"):
        source_key = _as_text(raw_key)
        message_id = source_key.rsplit(":", 1)[-1]
        fields = _normalize_hash(await broker._redis.hgetall(source_key))
        raw_queue = fields.get("queue")
        if raw_queue is None:
            conflicts.append(
                ConsistencyIssue("legacy_message_missing_queue", message_id)
            )
            continue
        queue = raw_queue
        try:
            broker._validate_queue(queue)
        except ValidationError as exc:
            conflicts.append(
                ConsistencyIssue("legacy_message_invalid_queue", message_id, str(exc))
            )
            continue
        target_key = _target_message_key(ns, queue, message_id, version="2")
        existing = _normalize_hash(await broker._redis.hgetall(target_key))
        if existing and existing != fields:
            conflicts.append(ConsistencyIssue("message_key_conflict", message_id, queue))
            continue
        was_resumed = bool(existing)
        if dry_run:
            (resumed if was_resumed else migrated).append(message_id)
            (resumed_keys if was_resumed else migrated_keys).append(source_key)
            continue
        if not existing:
            await broker._redis.hset(target_key, mapping=fields)
            pttl_fn = getattr(broker._redis, "pttl", None)
            if callable(pttl_fn):
                ttl_ms = int(await pttl_fn(source_key))
                if ttl_ms > 0:
                    await broker._redis.pexpire(target_key, ttl_ms)
        await broker._register_queue(queue)
        raw_name = fields.get("serializer_name")
        raw_version = fields.get("serializer_version")
        if raw_name is not None and raw_version is not None:
            await broker._record_serializer_identity(queue, raw_name, raw_version)
        await broker._redis.hset(broker._message_index_key(), message_id, queue)
        await broker._redis.unlink(source_key)
        (resumed if was_resumed else migrated).append(message_id)
        (resumed_keys if was_resumed else migrated_keys).append(source_key)

    if not dry_run and not conflicts:
        await broker._redis.set(broker._keyspace_version_key(), "2")
    return KeyspaceMigrationReport(
        ns,
        dry_run,
        tuple(sorted(migrated)),
        tuple(sorted(resumed)),
        tuple(conflicts),
        target_version="2",
        migrated_keys=tuple(sorted(migrated_keys)),
        resumed_keys=tuple(sorted(resumed_keys)),
    )


def _classify_v2_queue_key(
    ns: str, key: str, fields_queue: str | None
) -> tuple[str, str, str] | None:
    """Return ('message', queue, message_id) or ('kind', queue, kind) or None."""
    prefix = f"{ns}:queue:"
    if not key.startswith(prefix):
        return None
    rest = key[len(prefix) :]
    if fields_queue is not None:
        expected = f"{fields_queue}:message:"
        if rest.startswith(expected):
            return ("message", fields_queue, rest[len(expected) :])
    for kind in _QUEUE_KINDS:
        suffix = f":{kind}"
        if rest.endswith(suffix):
            return ("kind", rest[: -len(suffix)], kind)
    if ":message:" in rest:
        queue_part, msg_id = rest.rsplit(":message:", 1)
        return ("message", queue_part, msg_id)
    return None


async def _migrate_to_v3(
    broker: RedisBroker, *, dry_run: bool
) -> KeyspaceMigrationReport:
    ns = broker._namespace
    redis = broker._redis
    migrated: list[str] = []
    resumed: list[str] = []
    migrated_keys: list[str] = []
    resumed_keys: list[str] = []
    conflicts: list[ConsistencyIssue] = []

    # 1. Discover all v1 message hashes and v2 queue keys (never touching v3 `{...}` keys).
    v1_sources = sorted(
        {_as_text(raw) async for raw in redis.scan_iter(match=f"{ns}:message:*")}
    )
    v2_sources = sorted(
        {_as_text(raw) async for raw in redis.scan_iter(match=f"{ns}:queue:*")}
    )

    message_items: list[tuple[str, str, str, dict[str, str]]] = []
    dedup_index_items: list[tuple[str, str]] = []
    queue_kind_items: list[tuple[str, str, str]] = []
    planned_messages: dict[str, dict[str, str]] = {}

    for source_key in v1_sources:
        message_id = source_key.rsplit(":", 1)[-1]
        fields = _normalize_hash(await redis.hgetall(source_key))
        queue = fields.get("queue")
        if queue is None:
            conflicts.append(
                ConsistencyIssue("legacy_message_missing_queue", message_id)
            )
            continue
        try:
            broker._validate_queue(queue)
        except ValidationError as exc:
            conflicts.append(
                ConsistencyIssue("legacy_message_invalid_queue", message_id, str(exc))
            )
            continue
        message_items.append((source_key, queue, message_id, fields))

    for source_key in v2_sources:
        key_type = _as_text(await redis.type(source_key))
        fields_queue: str | None = None
        if key_type == "hash" and ":message:" in source_key[len(f"{ns}:queue:") :]:
            raw_q = await redis.hget(source_key, "queue")
            fields_queue = _as_text(raw_q) if raw_q is not None else None
        classified = _classify_v2_queue_key(ns, source_key, fields_queue)
        if classified is None:
            continue
        entry_type, queue, ident = classified
        if entry_type == "message":
            fields = _normalize_hash(await redis.hgetall(source_key))
            if "queue" not in fields:
                conflicts.append(
                    ConsistencyIssue("legacy_message_missing_queue", ident)
                )
                continue
            try:
                broker._validate_queue(queue)
            except ValidationError as exc:
                conflicts.append(
                    ConsistencyIssue("legacy_message_invalid_queue", ident, str(exc))
                )
                continue
            message_items.append((source_key, queue, ident, fields))
        else:
            try:
                broker._validate_queue(queue)
            except ValidationError as exc:
                conflicts.append(
                    ConsistencyIssue("legacy_queue_invalid_name", None, f"{queue}: {exc}")
                )
                continue
            if ident == "dedup-index":
                dedup_index_items.append((source_key, queue))
            else:
                queue_kind_items.append((source_key, queue, ident))

    # 2. Plan & conflict-check messages.
    message_actions: list[tuple[str, str, str, str, dict[str, str], bool]] = []
    for source_key, queue, message_id, fields in message_items:
        target_key = _target_message_key(ns, queue, message_id, version="3")
        from_planned = target_key in planned_messages
        existing = planned_messages.get(target_key)
        if existing is None:
            existing = _normalize_hash(await redis.hgetall(target_key))
        if existing:
            if existing != fields:
                conflicts.append(
                    ConsistencyIssue("message_key_conflict", message_id, queue)
                )
                continue
            if not from_planned:
                resumed.append(message_id)
            resumed_keys.append(source_key)
            message_actions.append(
                (source_key, target_key, queue, message_id, fields, True)
            )
        else:
            planned_messages[target_key] = fields
            migrated.append(message_id)
            migrated_keys.append(source_key)
            message_actions.append(
                (source_key, target_key, queue, message_id, fields, False)
            )

    # 3. Plan & conflict-check dedup keys and dedup-index ZSets.
    dedup_key_actions: list[tuple[str, str, str, int, bool, str]] = []
    dedup_index_actions: list[tuple[str, str, str, dict[str, float], bool]] = []
    for source_index_key, queue in dedup_index_items:
        entries = await redis.zrange(source_index_key, 0, -1, withscores=True)
        target_index_key = _target_queue_key(ns, queue, "dedup-index", version="3")
        target_entries: dict[str, float] = {}
        for raw_member, score in entries:
            old_dedup = _as_text(raw_member)
            new_dedup = _target_dedup_key(ns, queue, old_dedup)
            raw_val = await redis.get(old_dedup) if old_dedup != new_dedup else None
            pttl_fn = getattr(redis, "pttl", None)
            ttl_ms = (
                int(await pttl_fn(old_dedup))
                if callable(pttl_fn) and raw_val is not None
                else -1
            )
            if raw_val is not None and ttl_ms > 0:
                val = _as_text(raw_val)
                existing_val = await redis.get(new_dedup)
                if existing_val is not None and _as_text(existing_val) != val:
                    conflicts.append(
                        ConsistencyIssue("dedup_key_conflict", val, old_dedup)
                    )
                    continue
                was_resumed = existing_val is not None
                (resumed if was_resumed else migrated).append(old_dedup)
                (resumed_keys if was_resumed else migrated_keys).append(old_dedup)
                dedup_key_actions.append(
                    (old_dedup, new_dedup, val, ttl_ms, was_resumed, queue)
                )
                target_entries[new_dedup] = float(score)
            elif await redis.exists(new_dedup):
                target_entries[new_dedup] = float(score)

        existing_index = await redis.zrange(target_index_key, 0, -1, withscores=True)
        if existing_index:
            expected_sorted = sorted(
                (member, float(score)) for member, score in target_entries.items()
            )
            existing_sorted = sorted(
                (_as_text(member), float(score)) for member, score in existing_index
            )
            if existing_sorted != expected_sorted:
                conflicts.append(
                    ConsistencyIssue(
                        "queue_key_conflict",
                        detail=f"{source_index_key} -> {target_index_key}",
                    )
                )
                continue
            resumed.append(source_index_key)
            resumed_keys.append(source_index_key)
            dedup_index_actions.append(
                (source_index_key, target_index_key, queue, target_entries, True)
            )
        else:
            migrated.append(source_index_key)
            migrated_keys.append(source_index_key)
            dedup_index_actions.append(
                (source_index_key, target_index_key, queue, target_entries, False)
            )

    # 4. Plan & conflict-check queue structural keys.
    queue_kind_actions: list[tuple[str, str, str, str, bool]] = []
    for source_key, queue, kind in queue_kind_items:
        target_key = _target_queue_key(ns, queue, kind, version="3")
        if await redis.exists(target_key):
            src_snap = await _snapshot_queue_key(redis, source_key, kind)
            dst_snap = await _snapshot_queue_key(redis, target_key, kind)
            if src_snap != dst_snap:
                conflicts.append(
                    ConsistencyIssue(
                        "queue_key_conflict", detail=f"{source_key} -> {target_key}"
                    )
                )
                continue
            resumed.append(source_key)
            resumed_keys.append(source_key)
            queue_kind_actions.append((source_key, target_key, queue, kind, True))
        else:
            migrated.append(source_key)
            migrated_keys.append(source_key)
            queue_kind_actions.append((source_key, target_key, queue, kind, False))

    if dry_run or conflicts:
        return KeyspaceMigrationReport(
            ns,
            dry_run,
            tuple(sorted(set(migrated))),
            tuple(sorted(set(resumed))),
            tuple(conflicts),
            target_version="3",
            migrated_keys=tuple(sorted(set(migrated_keys))),
            resumed_keys=tuple(sorted(set(resumed_keys))),
        )

    # 5. Apply cleanly: write target keys before unlinking source keys (resumable).
    for source_key, target_key, queue, kind, was_resumed in queue_kind_actions:
        if not was_resumed:
            await _copy_key(redis, source_key, target_key, kind)
        await broker._register_queue(queue)
        await redis.unlink(source_key)

    for source_key, target_key, queue, message_id, fields, was_resumed in message_actions:
        if not was_resumed:
            await redis.hset(target_key, mapping=fields)
            pttl_fn = getattr(redis, "pttl", None)
            if callable(pttl_fn):
                ttl_ms = int(await pttl_fn(source_key))
                if ttl_ms > 0:
                    await redis.pexpire(target_key, ttl_ms)
        await broker._register_queue(queue)
        raw_name = fields.get("serializer_name")
        raw_version = fields.get("serializer_version")
        if raw_name is not None and raw_version is not None:
            sadd = getattr(redis, "sadd", None)
            if callable(sadd):
                await sadd(
                    _target_queue_key(ns, queue, "serializers", version="3"),
                    json.dumps([raw_name, raw_version]),
                )
        await redis.hset(broker._message_index_key(), message_id, queue)
        await redis.unlink(source_key)

    for old_dedup, new_dedup, val, ttl_ms, was_resumed, queue in dedup_key_actions:
        if not was_resumed:
            await redis.set(new_dedup, val, px=ttl_ms)
        owner_queue = await broker._message_queue(val)
        if owner_queue is None or owner_queue == queue:
            await redis.unlink(old_dedup)

    for (
        source_index_key,
        target_index_key,
        queue,
        target_entries,
        was_resumed,
    ) in dedup_index_actions:
        if not was_resumed and target_entries:
            await redis.zadd(target_index_key, target_entries)
        await broker._register_queue(queue)
        await redis.unlink(source_index_key)

    await redis.set(broker._keyspace_version_key(), "3")
    return KeyspaceMigrationReport(
        ns,
        False,
        tuple(sorted(set(migrated))),
        tuple(sorted(set(resumed))),
        (),
        target_version="3",
        migrated_keys=tuple(sorted(set(migrated_keys))),
        resumed_keys=tuple(sorted(set(resumed_keys))),
    )
