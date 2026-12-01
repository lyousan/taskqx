"""不改变状态机语义的异步生命周期钩子与可拦截中间件。"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, fields, replace
from datetime import datetime
from types import MappingProxyType
from typing import Any

from .errors import ValidationError
from .types import SubmitRequest, TaskMessage

Hook = Callable[..., Awaitable[None] | None]
SubmitInterceptor = Callable[
    [SubmitRequest], Awaitable[SubmitRequest | None] | SubmitRequest | None
]
HandleNext = Callable[[], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class HandleContext:
    """传递给 around_handle 拦截器的只读投递与解码消息上下文。"""

    message: TaskMessage
    delivery_id: str
    consumer_id: str
    attempt: int
    claimed_at: datetime
    lease_until: datetime

    @property
    def queue(self) -> str:
        return self.message.queue

    @property
    def message_id(self) -> str:
        return self.message.id

    @property
    def metadata(self) -> Mapping[str, Any]:
        return self.message.metadata


AroundHandleInterceptor = Callable[
    [HandleContext, HandleNext], Awaitable[None] | None
]
logger = logging.getLogger(__name__)


def _validate_interceptors(
    interceptors: Iterable[Any], *, label: str
) -> list[Any]:
    if isinstance(interceptors, (str, bytes)) or not isinstance(
        interceptors, Iterable
    ):
        raise ValidationError(f"{label} 必须是可迭代的拦截器集合")
    validated: list[Any] = []
    for interceptor in interceptors:
        if not callable(interceptor):
            raise ValidationError(f"{label} 拦截器必须可调用")
        validated.append(interceptor)
    return validated


def _freeze_request_metadata(request: SubmitRequest) -> SubmitRequest:
    if request.metadata is None:
        return request
    if not isinstance(request.metadata, Mapping):
        raise ValidationError("metadata 必须是 Mapping 或 None")
    if isinstance(request.metadata, MappingProxyType):
        return request
    return replace(request, metadata=MappingProxyType(dict(request.metadata)))


_IMMUTABLE_SUBMIT_FIELDS = tuple(
    field.name for field in fields(SubmitRequest) if field.name != "metadata"
)


def _ensure_only_metadata_changed(
    original: SubmitRequest, updated: SubmitRequest
) -> None:
    for field_name in _IMMUTABLE_SUBMIT_FIELDS:
        before = getattr(original, field_name)
        after = getattr(updated, field_name)
        if before is after:
            continue
        if isinstance(before, bool) != isinstance(after, bool):
            raise ValidationError(
                f"submit interceptor 仅允许修改 metadata，不允许修改 {field_name}"
            )
        try:
            changed = bool(before != after)
        except TypeError:
            changed = True
        if changed:
            raise ValidationError(
                f"submit interceptor 仅允许修改 metadata，不允许修改 {field_name}"
            )


def _unfreeze_request_metadata(request: SubmitRequest) -> SubmitRequest:
    if request.metadata is None:
        return request
    if not isinstance(request.metadata, Mapping):
        raise ValidationError("metadata 必须是 Mapping 或 None")
    return replace(request, metadata=dict(request.metadata))


async def run_around_handle(
    interceptors: Iterable[AroundHandleInterceptor],
    context: HandleContext,
    inner: HandleNext,
) -> None:
    """按注册顺序以洋葱模型执行 around_handle 拦截器链。"""

    chain = tuple(interceptors)
    call = inner
    for interceptor in reversed(chain):
        next_call = call

        async def _step(
            current_interceptor: AroundHandleInterceptor = interceptor,
            downstream: HandleNext = next_call,
        ) -> None:
            called = False

            async def _guarded_downstream() -> None:
                nonlocal called
                if called:
                    raise ValidationError("around_handle 拦截器不得重复调用 call_next()")
                called = True
                await downstream()

            result = current_interceptor(context, _guarded_downstream)
            if inspect.isawaitable(result):
                await result

        call = _step
    await call()


class Middleware:
    """轻量钩子与拦截器容器，适合接入日志、指标、上下文校验与链路追踪。"""

    def __init__(
        self,
        *,
        fail_fast: bool = False,
        submit_interceptors: Iterable[SubmitInterceptor] = (),
        around_handle: Iterable[AroundHandleInterceptor] = (),
    ) -> None:
        self._hooks: dict[str, list[Hook]] = {}
        self.fail_fast = fail_fast
        self._submit_interceptors: list[SubmitInterceptor] = _validate_interceptors(
            submit_interceptors, label="submit_interceptors"
        )
        self._around_handle_interceptors: list[AroundHandleInterceptor] = (
            _validate_interceptors(around_handle, label="around_handle")
        )

    @property
    def submit_interceptors(self) -> tuple[SubmitInterceptor, ...]:
        """返回已注册的提交拦截器只读快照。"""

        return tuple(self._submit_interceptors)

    @property
    def around_handle_interceptors(self) -> tuple[AroundHandleInterceptor, ...]:
        """返回已注册的 around_handle 拦截器只读快照。"""

        return tuple(self._around_handle_interceptors)

    def add(self, event: str, hook: Hook) -> None:
        """注册一个只读事件钩子。钩子不得修改传入的不可变消息。"""

        self._hooks.setdefault(event, []).append(hook)

    def has_hooks(self, event: str) -> bool:
        """返回指定事件是否已注册至少一个只读钩子。"""

        return bool(self._hooks.get(event))

    def add_submit_interceptor(self, interceptor: SubmitInterceptor) -> None:
        """注册一个在 envelope 序列化前执行的提交拦截器。"""

        if not callable(interceptor):
            raise ValidationError("submit interceptor 必须可调用")
        self._submit_interceptors.append(interceptor)

    def add_around_handle(self, interceptor: AroundHandleInterceptor) -> None:
        """注册一个在 Worker 中以洋葱模型包裹 handler 的拦截器。"""

        if not callable(interceptor):
            raise ValidationError("around_handle interceptor 必须可调用")
        self._around_handle_interceptors.append(interceptor)

    async def apply_submit_interceptors(
        self, request: SubmitRequest
    ) -> SubmitRequest:
        """按注册顺序在序列化前执行提交拦截器。"""

        if not isinstance(request, SubmitRequest):
            raise ValidationError("submit 只接受 SubmitRequest 或关键字参数")
        if not self._submit_interceptors:
            return request
        current = _freeze_request_metadata(request)
        for interceptor in self._submit_interceptors:
            updated = interceptor(current)
            if inspect.isawaitable(updated):
                updated = await updated
            if updated is None:
                continue
            if not isinstance(updated, SubmitRequest):
                raise ValidationError("submit interceptor 必须返回 SubmitRequest 或 None")
            _ensure_only_metadata_changed(current, updated)
            current = _freeze_request_metadata(updated)
        return _unfreeze_request_metadata(current)

    async def emit(self, event: str, *args: Any) -> None:
        """按注册顺序执行一个事件的所有钩子。"""

        for hook in self._hooks.get(event, []):
            try:
                result = hook(*args)
                if inspect.isawaitable(result):
                    await result
            except Exception:
                if self.fail_fast:
                    raise
                logger.exception(
                    "taskqx middleware hook failed", extra={"event": event}
                )
