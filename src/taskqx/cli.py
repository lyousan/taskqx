"""Taskqx 的安全运维命令行，仅调用公开 Broker/Admin API。"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import signal
import sys
from dataclasses import asdict, is_dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any

from .broker import RedisBroker, SQLiteBroker
from .errors import (
    SerializerUnavailableError,
    UnsupportedCapabilityError,
    ValidationError,
)
from .naming import validate_persistent_name


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="taskqx")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--sqlite", metavar="PATH", default="taskqx.db")
    source.add_argument("--redis-url", metavar="URL")
    parser.add_argument("--namespace", default="taskqx")
    parser.add_argument("--cluster-mode", action="store_true")
    parser.add_argument("--json", action="store_true", dest="as_json")
    parser.add_argument("--include-payload", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True)
    queue = commands.add_parser("queue").add_subparsers(
        dest="queue_command", required=True
    )
    queue_list = queue.add_parser("list")
    queue_list.add_argument("--cursor", default=None)
    queue_list.add_argument("--limit", type=int, default=100)
    queue.add_parser("inspect").add_argument("queue")
    queue.add_parser("list-dead-letters").add_argument("queue")
    queue.add_parser("check-consistency").add_argument("queue")
    repair = queue.add_parser("repair-consistency")
    repair.add_argument("queue")
    repair.add_argument("--apply", action="store_true")
    repair.add_argument("--yes", action="store_true")
    queue_delete = queue.add_parser("delete")
    queue_delete.add_argument("queue")
    queue_delete.add_argument("--yes", action="store_true")
    queue_cleanup = queue.add_parser("cleanup")
    queue_cleanup.add_argument("queue", nargs="?", default=None)
    queue_cleanup.add_argument("--limit", type=int, default=None)
    queue_cleanup.add_argument("--yes", action="store_true")
    for control_command in ("pause", "resume"):
        queue_control = queue.add_parser(control_command)
        queue_control.add_argument("queue")
        queue_control.add_argument("--yes", action="store_true")
    message = commands.add_parser("message").add_subparsers(
        dest="message_command", required=True
    )
    message.add_parser("inspect").add_argument("message_id")
    cancel = message.add_parser("cancel")
    cancel.add_argument("message_id")
    cancel.add_argument("--reason", default=None)
    cancel.add_argument("--yes", action="store_true")
    dlq = commands.add_parser("dlq").add_subparsers(dest="dlq_command", required=True)
    dlq_list = dlq.add_parser("list")
    dlq_list.add_argument("queue")
    dlq_list.add_argument("--cursor", default=None)
    dlq_list.add_argument("--limit", type=int, default=None)
    replay = dlq.add_parser("replay")
    replay.add_argument("queue")
    replay.add_argument("message_id")
    _add_replay_dedup_args(replay)
    replay.add_argument("--yes", action="store_true")
    dlq_replay_batch = dlq.add_parser("replay-batch")
    dlq_replay_batch.add_argument("queue")
    _add_batch_filter_args(dlq_replay_batch, include_error_type=True)
    _add_replay_dedup_args(dlq_replay_batch)
    dlq_replay_batch.add_argument(
        "--no-reset-attempt", action="store_false", dest="reset_attempt", default=True
    )
    dlq_delete = dlq.add_parser("delete")
    dlq_delete.add_argument("queue")
    dlq_delete.add_argument("message_id")
    dlq_delete.add_argument("--yes", action="store_true")
    dlq_purge = dlq.add_parser("purge")
    dlq_purge.add_argument("queue")
    _add_batch_filter_args(dlq_purge, include_error_type=True)
    eq = commands.add_parser("eq").add_subparsers(dest="eq_command", required=True)
    eq_list = eq.add_parser("list")
    eq_list.add_argument("queue")
    eq_list.add_argument("--cursor", default=None)
    eq_list.add_argument("--limit", type=int, default=None)
    eq_replay = eq.add_parser("replay")
    eq_replay.add_argument("queue")
    eq_replay.add_argument("message_id")
    eq_replay.add_argument("--expires-at", default=None)
    _add_replay_dedup_args(eq_replay)
    eq_replay.add_argument("--yes", action="store_true")
    eq_replay_batch = eq.add_parser("replay-batch")
    eq_replay_batch.add_argument("queue")
    _add_batch_filter_args(eq_replay_batch, include_error_type=False)
    eq_replay_batch.add_argument("--expires-at", default=None)
    _add_replay_dedup_args(eq_replay_batch)
    eq_delete = eq.add_parser("delete")
    eq_delete.add_argument("queue")
    eq_delete.add_argument("message_id")
    eq_delete.add_argument("--yes", action="store_true")
    eq_purge = eq.add_parser("purge")
    eq_purge.add_argument("queue")
    _add_batch_filter_args(eq_purge, include_error_type=False)
    scheduler = commands.add_parser("scheduler").add_subparsers(
        dest="scheduler_command", required=True
    )
    scheduler_run = scheduler.add_parser("run")
    scheduler_run.add_argument("--queue", action="append", dest="queues", default=None)
    scheduler_run.add_argument("--queues", dest="queues_csv", default=None)
    scheduler_run.add_argument("--interval", type=float, default=1.0)
    scheduler_run.add_argument("--once", action="store_true")
    scheduler_run.add_argument("--max-ticks", type=int, default=None)
    commands.add_parser("health")
    redis = commands.add_parser("redis").add_subparsers(
        dest="redis_command", required=True
    )
    migrate_keyspace = redis.add_parser("migrate-keyspace")
    migrate_keyspace.add_argument("--apply", action="store_true")
    migrate_keyspace.add_argument("--yes", action="store_true")
    migrate_keyspace.add_argument("--target-version", choices=("2", "3"), default=None)
    migrate_keyspace.add_argument(
        "--cluster-mode", action="store_true", default=argparse.SUPPRESS
    )
    for interactive_command in ("tui", "shell"):
        interactive = commands.add_parser(interactive_command)
        interactive_source = interactive.add_mutually_exclusive_group()
        interactive_source.add_argument(
            "--sqlite", metavar="PATH", default=argparse.SUPPRESS
        )
        interactive_source.add_argument(
            "--redis-url", metavar="URL", default=argparse.SUPPRESS
        )
        interactive.add_argument("--namespace", default=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except (ValidationError, UnsupportedCapabilityError) as exc:
        print(f"taskqx: error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001 - surface backend connection failures cleanly to operators
        print(
            f"taskqx: backend unavailable: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        return 1


async def _run(args: argparse.Namespace) -> int:
    broker: SQLiteBroker | RedisBroker
    cluster_mode = bool(getattr(args, "cluster_mode", False))
    if args.redis_url:
        broker = RedisBroker.from_url(
            args.redis_url, namespace=args.namespace, cluster_mode=cluster_mode
        )
    else:
        if cluster_mode:
            raise ValidationError("--cluster-mode 仅适用于 Redis backend")
        broker = SQLiteBroker(args.sqlite)
    backend = "redis" if args.redis_url else "sqlite"
    namespace = args.namespace if args.redis_url else None
    context = {"backend": backend, "namespace": namespace}
    if args.command in {"tui", "shell"}:
        return await _run_interactive(
            args, broker, backend=backend, namespace=namespace
        )
    async with broker:
        if args.command == "redis":
            if not args.redis_url:
                raise ValidationError("redis migrate-keyspace 需要 --redis-url")
            assert isinstance(broker, RedisBroker)
            if args.apply and not args.yes:
                raise ValidationError(
                    "迁移 Redis keyspace 会改变持久化消息；请同时传入 --apply --yes"
                )
            if cluster_mode and args.target_version == "2":
                raise ValidationError("--cluster-mode 与 --target-version 2 不能同时使用")
            target_version = args.target_version or ("3" if cluster_mode else None)
            migration_report = await broker.migrate_keyspace(
                dry_run=not args.apply, target_version=target_version
            )
            _print(migration_report, args)
            return 1 if migration_report.conflicts else 0
        if args.command == "health":
            report = await broker.health_check()
            _print(report, args)
            return 0 if report.healthy else 1
        if args.command == "queue":
            return await _run_queue(args, broker, context=context)
        if args.command == "message":
            if args.message_command == "inspect":
                value = await broker.inspect_message(args.message_id)
                if value is None:
                    raise ValidationError("未找到指定消息")
                return _print({**context, "message": value}, args)
            if not args.yes:
                raise ValidationError("取消消息会改变消息状态；请显式传入 --yes")
            result = await broker.cancel_message(args.message_id, reason=args.reason)
            message_snapshot: Any = None
            try:
                message_snapshot = await broker.inspect_message(args.message_id)
            except SerializerUnavailableError:
                message_snapshot = None
            output: dict[str, Any] = {
                **context,
                "message_id": result.message_id,
                "cancelled": result.cancelled,
                "status": result.status.value if result.status is not None else None,
                "reason": result.reason,
            }
            if message_snapshot is not None:
                output["message"] = message_snapshot
            return _print(output, args)
        if args.command == "dlq":
            return await _run_dlq(args, broker, context=context)
        if args.command == "eq":
            return await _run_eq(args, broker, context=context)
        if args.command == "scheduler":
            return await _run_scheduler(args, broker, context=context)
        raise ValidationError(f"未知命令: {args.command}")


def _add_replay_dedup_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--target-queue", default=None)
    parser.add_argument(
        "--dedup-mode", choices=("keep", "remove", "replace"), default="keep"
    )
    parser.add_argument("--dedup-scope", default=None)
    parser.add_argument("--dedup-key", default=None)
    parser.add_argument("--dedup-ttl", type=float, default=None)


def _add_batch_filter_args(
    parser: argparse.ArgumentParser, *, include_error_type: bool
) -> None:
    if include_error_type:
        parser.add_argument("--error-type", default=None)
    parser.add_argument("--workflow-id", default=None)
    parser.add_argument("--since", default=None)
    parser.add_argument("--until", default=None)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--yes", action="store_true")


def _parse_iso_datetime(value: str | None, *, label: str) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValidationError(f"{label} 必须是 ISO-8601 时间字符串") from exc
    if parsed.tzinfo is None:
        raise ValidationError(f"{label} 必须带时区")
    return parsed


def _parse_positive_seconds(
    value: float | None, *, label: str
) -> timedelta | None:
    if value is None:
        return None
    if math.isnan(value) or math.isinf(value) or value <= 0:
        raise ValidationError(f"{label} 必须为正数秒")
    return timedelta(seconds=value)


def _batch_result_payload(
    context: dict[str, Any], result: Any
) -> dict[str, Any]:
    return {
        **context,
        "queue": result.queue,
        "dry_run": result.dry_run,
        "matched": result.matched,
        "processed": result.processed,
        "skipped": result.skipped,
        "errors": list(result.errors),
        "message_ids": list(result.message_ids),
    }


async def _print_audit_list(
    args: argparse.Namespace,
    *,
    context: dict[str, Any],
    field: str,
    list_all: Any,
    page_fn: Any,
) -> int:
    if args.cursor is None and args.limit is None:
        return _print(
            {**context, "queue": args.queue, field: await list_all(args.queue)}, args
        )
    page = await page_fn(args.queue, cursor=args.cursor, limit=args.limit or 100)
    return _print(
        {
            **context,
            "queue": args.queue,
            field: page.items,
            "next_cursor": page.next_cursor,
            "total": page.total,
        },
        args,
    )


async def _delete_audit_item(
    args: argparse.Namespace,
    *,
    context: dict[str, Any],
    prompt: str,
    delete_fn: Any,
) -> int:
    if not args.yes:
        raise ValidationError(prompt)
    deleted = await delete_fn(args.queue, args.message_id)
    return _print(
        {
            **context,
            "queue": args.queue,
            "message_id": args.message_id,
            "deleted": deleted,
        },
        args,
    )


async def _run_dlq(
    args: argparse.Namespace,
    broker: SQLiteBroker | RedisBroker,
    *,
    context: dict[str, Any],
) -> int:
    if args.dlq_command == "list":
        return await _print_audit_list(
            args,
            context=context,
            field="dead_letters",
            list_all=broker.admin.list_dead_letters,
            page_fn=broker.admin.page_dead_letters,
        )
    if args.dlq_command == "delete":
        return await _delete_audit_item(
            args,
            context=context,
            prompt="删除死信会永久移除消息记录；请显式传入 --yes",
            delete_fn=broker.admin.delete_dead_letter,
        )
    if args.dlq_command == "replay":
        if not args.yes:
            raise ValidationError("DLQ replay 会改变队列状态；请显式传入 --yes")
        dedup_ttl = _parse_positive_seconds(args.dedup_ttl, label="dedup_ttl")
        await broker.admin.replay_dead_letter(
            args.queue,
            args.message_id,
            target_queue=args.target_queue,
            dedup_mode=args.dedup_mode,
            dedup_scope=args.dedup_scope,
            dedup_key=args.dedup_key,
            dedup_ttl=dedup_ttl,
        )
        return _print(
            {
                **context,
                "replayed": args.message_id,
                "queue": args.target_queue or args.queue,
            },
            args,
        )
    if args.apply and not args.yes:
        raise ValidationError("批量 DLQ 操作会改变队列状态；请同时传入 --apply --yes")
    since = _parse_iso_datetime(args.since, label="since")
    until = _parse_iso_datetime(args.until, label="until")
    if args.dlq_command == "replay-batch":
        dedup_ttl = _parse_positive_seconds(args.dedup_ttl, label="dedup_ttl")
        result = await broker.admin.replay_dead_letters(
            args.queue,
            error_type=args.error_type,
            workflow_id=args.workflow_id,
            since=since,
            until=until,
            limit=args.limit,
            dry_run=not args.apply,
            reset_attempt=args.reset_attempt,
            target_queue=args.target_queue,
            dedup_mode=args.dedup_mode,
            dedup_scope=args.dedup_scope,
            dedup_key=args.dedup_key,
            dedup_ttl=dedup_ttl,
        )
        return _print(_batch_result_payload(context, result), args)
    result = await broker.admin.purge_dead_letters(
        args.queue,
        error_type=args.error_type,
        workflow_id=args.workflow_id,
        since=since,
        until=until,
        limit=args.limit,
        dry_run=not args.apply,
    )
    return _print(_batch_result_payload(context, result), args)


async def _run_eq(
    args: argparse.Namespace,
    broker: SQLiteBroker | RedisBroker,
    *,
    context: dict[str, Any],
) -> int:
    if args.eq_command == "list":
        return await _print_audit_list(
            args,
            context=context,
            field="expired",
            list_all=broker.admin.list_expired,
            page_fn=broker.admin.page_expired,
        )
    if args.eq_command == "delete":
        return await _delete_audit_item(
            args,
            context=context,
            prompt="删除过期消息会永久移除消息记录；请显式传入 --yes",
            delete_fn=broker.admin.delete_expired,
        )
    if args.eq_command == "replay":
        if not args.yes:
            raise ValidationError("EQ replay 会改变队列状态；请显式传入 --yes")
        expires_at = _parse_iso_datetime(args.expires_at, label="expires_at")
        dedup_ttl = _parse_positive_seconds(args.dedup_ttl, label="dedup_ttl")
        await broker.admin.replay_expired(
            args.queue,
            args.message_id,
            expires_at=expires_at,
            target_queue=args.target_queue,
            dedup_mode=args.dedup_mode,
            dedup_scope=args.dedup_scope,
            dedup_key=args.dedup_key,
            dedup_ttl=dedup_ttl,
        )
        return _print(
            {
                **context,
                "replayed": args.message_id,
                "queue": args.target_queue or args.queue,
            },
            args,
        )
    if args.apply and not args.yes:
        raise ValidationError("批量 EQ 操作会改变队列状态；请同时传入 --apply --yes")
    since = _parse_iso_datetime(args.since, label="since")
    until = _parse_iso_datetime(args.until, label="until")
    if args.eq_command == "replay-batch":
        expires_at = _parse_iso_datetime(args.expires_at, label="expires_at")
        dedup_ttl = _parse_positive_seconds(args.dedup_ttl, label="dedup_ttl")
        result = await broker.admin.replay_expired_messages(
            args.queue,
            workflow_id=args.workflow_id,
            since=since,
            until=until,
            limit=args.limit,
            dry_run=not args.apply,
            expires_at=expires_at,
            target_queue=args.target_queue,
            dedup_mode=args.dedup_mode,
            dedup_scope=args.dedup_scope,
            dedup_key=args.dedup_key,
            dedup_ttl=dedup_ttl,
        )
        return _print(_batch_result_payload(context, result), args)
    result = await broker.admin.purge_expired(
        args.queue,
        workflow_id=args.workflow_id,
        since=since,
        until=until,
        limit=args.limit,
        dry_run=not args.apply,
    )
    return _print(_batch_result_payload(context, result), args)


async def _run_scheduler(
    args: argparse.Namespace,
    broker: SQLiteBroker | RedisBroker,
    *,
    context: dict[str, Any],
) -> int:
    interval = _parse_positive_seconds(args.interval, label="interval")
    assert interval is not None
    if args.max_ticks is not None:
        if isinstance(args.max_ticks, bool) or args.max_ticks < 1:
            raise ValidationError("max-ticks 必须为正整数")
        if args.once and args.max_ticks != 1:
            raise ValidationError("--once 与 --max-ticks 不能同时指定冲突值")
    max_ticks = 1 if args.once else args.max_ticks
    raw_queues: list[str] = []
    for item in args.queues or ():
        raw_queues.extend(part for part in item.split(",") if part)
    if args.queues_csv:
        raw_queues.extend(part for part in args.queues_csv.split(",") if part)
    queues: tuple[str, ...] | None = (
        tuple(dict.fromkeys(raw_queues)) if raw_queues else None
    )
    if queues is not None:
        for queue in queues:
            validate_persistent_name(queue, label="queue")
    scheduler = broker.scheduler(queues=queues, interval=interval)
    if max_ticks is not None:
        ticks = 0
        processed = 0
        try:
            for idx in range(max_ticks):
                processed += await scheduler.tick()
                ticks += 1
                if idx + 1 < max_ticks:
                    await asyncio.sleep(interval.total_seconds())
        finally:
            await scheduler.close()
        return _print(
            {
                **context,
                "queues": list(queues) if queues is not None else None,
                "interval_seconds": interval.total_seconds(),
                "ticks": ticks,
                "processed": processed,
            },
            args,
        )

    loop = asyncio.get_running_loop()
    registered: list[tuple[signal.Signals, Any]] = []
    close_task: asyncio.Task[None] | None = None

    def _on_signal() -> None:
        nonlocal close_task
        if close_task is None:
            close_task = loop.create_task(scheduler.close())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            previous = signal.getsignal(sig)
            loop.add_signal_handler(sig, _on_signal)
            registered.append((sig, previous))
        except (NotImplementedError, RuntimeError):
            pass
    try:
        try:
            await scheduler.run()
        except asyncio.CancelledError:
            await scheduler.close()
    finally:
        for sig, previous in registered:
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.remove_signal_handler(sig)
            if (
                previous is not None
                and getattr(previous, "__module__", "") != "asyncio.unix_events"
            ):
                with contextlib.suppress(ValueError, OSError):
                    signal.signal(sig, previous)
        if close_task is not None:
            await asyncio.gather(close_task, return_exceptions=True)
    return _print(
        {
            **context,
            "queues": list(queues) if queues is not None else None,
            "interval_seconds": interval.total_seconds(),
            "status": "stopped",
        },
        args,
    )


async def _run_queue(
    args: argparse.Namespace,
    broker: SQLiteBroker | RedisBroker,
    *,
    context: dict[str, Any],
) -> int:
    if args.queue_command == "list":
        page = await broker.list_queues(cursor=args.cursor, limit=args.limit)
        return _print(
            {
                **context,
                "queues": page.items,
                "next_cursor": page.next_cursor,
                "total": page.total,
            },
            args,
        )
    if args.queue_command == "inspect":
        return _print(
            {
                **context,
                "queue": args.queue,
                "stats": await broker.inspect(args.queue),
            },
            args,
        )
    if args.queue_command == "list-dead-letters":
        return _print(
            {
                **context,
                "queue": args.queue,
                "dead_letters": await broker.admin.list_dead_letters(args.queue),
            },
            args,
        )
    if args.queue_command == "check-consistency":
        consistency_report = await broker.check_consistency(args.queue)
        _print(consistency_report, args)
        return 0 if consistency_report.consistent else 1
    if args.queue_command == "delete":
        if not args.yes:
            raise ValidationError("删除队列会永久移除所有消息与审计记录；请显式传入 --yes")
        deleted = await broker.admin.delete_queue(args.queue)
        return _print({**context, "queue": args.queue, "deleted": deleted}, args)
    if args.queue_command == "cleanup":
        if not args.yes:
            raise ValidationError("清理到期终态消息会永久删除记录；请显式传入 --yes")
        cleaned = await broker.cleanup(args.queue, limit=args.limit)
        return _print({**context, "queue": args.queue, "cleaned": cleaned}, args)
    if args.queue_command in {"pause", "resume"}:
        paused = args.queue_command == "pause"
        if not args.yes:
            verb = "暂停" if paused else "恢复"
            raise ValidationError(f"{verb}队列会改变消费状态；请显式传入 --yes")
        if paused:
            await broker.pause_queue(args.queue)
        else:
            await broker.resume_queue(args.queue)
        return _print({**context, "queue": args.queue, "paused": paused}, args)
    if args.apply and not args.yes:
        raise ValidationError(
            "修复一致性会改变持久化索引；请同时传入 --apply --yes"
        )
    return _print(
        await broker.repair_consistency(args.queue, dry_run=not args.apply),
        args,
    )


async def _run_interactive(
    args: argparse.Namespace,
    broker: SQLiteBroker | RedisBroker,
    *,
    backend: str,
    namespace: str | None,
) -> int:
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        print(
            "taskqx: error: 交互式界面需要 TTY；请改用现有 JSON CLI", file=sys.stderr
        )
        return 2
    try:
        if args.command == "tui":
            from .tui import run_tui

            return await run_tui(
                broker,
                backend=backend,
                namespace=namespace,
            )
        from .shell import run_shell

        return await run_shell(broker, backend=backend, namespace=namespace)
    except ModuleNotFoundError as exc:
        if exc.name in {"rich", "textual", "prompt_toolkit"}:
            print("taskqx: error: 交互式界面需要安装 taskqx[tui]", file=sys.stderr)
            return 2
        raise
    finally:
        await broker.close()


def _print(value: Any, args: argparse.Namespace) -> int:
    rendered = _safe_value(value, include_payload=args.include_payload)
    if args.as_json:
        print(json.dumps(rendered, ensure_ascii=False, default=str, sort_keys=True))
    else:
        print(
            json.dumps(
                rendered, ensure_ascii=False, default=str, indent=2, sort_keys=True
            )
        )
    return 0


def _safe_value(value: Any, *, include_payload: bool) -> Any:
    if isinstance(value, Enum):
        return value.value
    if is_dataclass(value):
        value = asdict(value)  # type: ignore[arg-type]  # is_dataclass 是运行时 adapter 边界
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_safe_value(item, include_payload=include_payload) for item in value]
    if isinstance(value, dict):
        return {
            key: (item if key != "payload" or include_payload else "<redacted>")
            for key, item in (
                (key, _safe_value(item, include_payload=include_payload))
                for key, item in value.items()
            )
        }
    return value
