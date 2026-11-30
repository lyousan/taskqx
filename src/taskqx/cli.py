"""Taskqx 的安全运维命令行，仅调用公开 Broker/Admin API。"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict, is_dataclass
from datetime import datetime
from typing import Any

from .broker import RedisBroker, SQLiteBroker
from .errors import (
    SerializerUnavailableError,
    UnsupportedCapabilityError,
    ValidationError,
)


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
    queue.add_parser("inspect").add_argument("queue")
    queue.add_parser("list-dead-letters").add_argument("queue")
    queue.add_parser("check-consistency").add_argument("queue")
    repair = queue.add_parser("repair-consistency")
    repair.add_argument("queue")
    repair.add_argument("--apply", action="store_true")
    repair.add_argument("--yes", action="store_true")
    message = commands.add_parser("message").add_subparsers(
        dest="message_command", required=True
    )
    message.add_parser("inspect").add_argument("message_id")
    cancel = message.add_parser("cancel")
    cancel.add_argument("message_id")
    cancel.add_argument("--reason", default=None)
    cancel.add_argument("--yes", action="store_true")
    dlq = commands.add_parser("dlq").add_subparsers(dest="dlq_command", required=True)
    replay = dlq.add_parser("replay")
    replay.add_argument("queue")
    replay.add_argument("message_id")
    replay.add_argument("--target-queue")
    replay.add_argument(
        "--dedup-mode", choices=("keep", "remove", "replace"), default="keep"
    )
    replay.add_argument("--yes", action="store_true")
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
                        "dead_letters": await broker.admin.list_dead_letters(
                            args.queue
                        ),
                    },
                    args,
                )
            if args.queue_command == "check-consistency":
                consistency_report = await broker.check_consistency(args.queue)
                _print(consistency_report, args)
                return 0 if consistency_report.consistent else 1
            if args.apply and not args.yes:
                raise ValidationError(
                    "修复一致性会改变持久化索引；请同时传入 --apply --yes"
                )
            return _print(
                await broker.repair_consistency(args.queue, dry_run=not args.apply),
                args,
            )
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
        if not args.yes:
            raise ValidationError("DLQ replay 会改变队列状态；请显式传入 --yes")
        await broker.admin.replay_dead_letter(
            args.queue,
            args.message_id,
            target_queue=args.target_queue,
            dedup_mode=args.dedup_mode,
        )
        return _print(
            {
                **context,
                "replayed": args.message_id,
                "queue": args.target_queue or args.queue,
            },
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
    if is_dataclass(value):
        value = asdict(value)  # type: ignore[arg-type]  # is_dataclass 是运行时 adapter 边界
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, list):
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
