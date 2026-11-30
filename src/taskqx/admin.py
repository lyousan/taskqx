"""后端共用的管理 API 规则。"""

from __future__ import annotations

from datetime import datetime, timedelta

from .errors import ValidationError

MAX_ADMIN_BATCH_LIMIT = 1000


def validate_batch_filters(
    *,
    error_type: str | None,
    workflow_id: str | None,
    since: datetime | None,
    until: datetime | None,
    limit: int,
    dry_run: bool,
) -> int:
    """校验批量 Admin 查询与变更的过滤条件、上界与 dry_run 参数。"""

    if error_type is not None and not isinstance(error_type, str):
        raise ValidationError("error_type 必须是字符串或 None")
    if workflow_id is not None and not isinstance(workflow_id, str):
        raise ValidationError("workflow_id 必须是字符串或 None")
    if since is not None and (not isinstance(since, datetime) or since.tzinfo is None):
        raise ValidationError("since 必须带时区")
    if until is not None and (not isinstance(until, datetime) or until.tzinfo is None):
        raise ValidationError("until 必须带时区")
    if since is not None and until is not None and since > until:
        raise ValidationError("since 不能晚于 until")
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or not 1 <= limit <= MAX_ADMIN_BATCH_LIMIT
    ):
        raise ValidationError(f"limit 必须是 1 到 {MAX_ADMIN_BATCH_LIMIT} 的整数")
    if not isinstance(dry_run, bool):
        raise ValidationError("dry_run 必须是布尔值")
    return limit


def validate_replay_dedup_options(
    *,
    dedup_mode: str | None,
    reuse_dedup: bool | None,
    dedup_scope: str | None,
    dedup_key: str | None,
    dedup_ttl: timedelta | None,
    default_dedup_ttl: timedelta | None,
) -> str:
    """校验批量/单条 replay 的 dedup 策略与替换参数一致性。"""

    mode = resolve_replay_dedup_mode(
        dedup_mode=dedup_mode,
        reuse_dedup=reuse_dedup,
        has_replacement=dedup_scope is not None
        or dedup_key is not None
        or dedup_ttl is not None,
    )
    if mode == "replace":
        if (dedup_scope is None) != (dedup_key is None) or dedup_key is None:
            raise ValidationError("dedup_scope 与 dedup_key 必须同时提供")
        ttl = default_dedup_ttl if dedup_ttl is None else dedup_ttl
        if ttl is None or ttl.total_seconds() <= 0:
            raise ValidationError("替换 dedup 时必须提供正数 dedup_ttl 或配置默认值")
    return mode


def resolve_replay_dedup_mode(
    *, dedup_mode: str | None, reuse_dedup: bool | None, has_replacement: bool
) -> str:
    """解析互斥的 keep/remove/replace 策略，并兼容旧 ``reuse_dedup``。"""

    if dedup_mode is None:
        return (
            "keep"
            if reuse_dedup is None or reuse_dedup
            else "replace"
            if has_replacement
            else "remove"
        )
    if dedup_mode not in {"keep", "remove", "replace"}:
        raise ValidationError("dedup_mode 必须是 keep、remove 或 replace")
    if reuse_dedup is not None and reuse_dedup != (dedup_mode == "keep"):
        raise ValidationError("dedup_mode 与 reuse_dedup 不能表达冲突的策略")
    if dedup_mode in {"keep", "remove"} and has_replacement:
        raise ValidationError(f"dedup_mode={dedup_mode!r} 时不能指定新的 dedup 参数")
    if dedup_mode == "replace" and not has_replacement:
        raise ValidationError("dedup_mode='replace' 必须提供新的 dedup 参数")
    return dedup_mode
