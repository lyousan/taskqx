"""Cross-backend conformance tests for submit and around_handle interceptors."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from taskqx import (
    AroundHandleInterceptor,
    BrokerClosedError,
    BrokerEvent,
    ConsumerOptions,
    FinishOutcome,
    HandleContext,
    HandleNext,
    HandlerTimeoutError,
    MetricsSink,
    Middleware,
    PayloadDecodingError,
    QueueConfig,
    RedisBroker,
    RejectMessage,
    RetryableError,
    RetryPolicy,
    SQLiteBroker,
    SubmitInterceptor,
    SubmitRequest,
    TaskBroker,
    TaskConsumer,
    TaskDelivery,
    TaskMessage,
    TaskWorker,
    ValidationError,
)

Broker = SQLiteBroker | RedisBroker


@pytest.fixture(params=("sqlite", pytest.param("redis", marks=pytest.mark.redis)))
async def backend_name(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def _open_broker(
    backend: str,
    tmp_path: Path,
    *,
    middleware: Middleware | None = None,
    metrics: MetricsSink | None = None,
    queues: dict[str, QueueConfig] | None = None,
) -> tuple[Broker, str | None]:
    broker: Broker
    if backend == "sqlite":
        broker = SQLiteBroker(
            tmp_path / f"interceptors-{uuid4()}.db",
            middleware=middleware,
            metrics=metrics,
            queues=queues,
        )
        await broker.start()
        return broker, None

    pytest.importorskip("redis.asyncio")
    namespace = f"taskqx-interceptors-{uuid4()}"
    broker = RedisBroker.from_url(
        namespace=namespace,
        middleware=middleware,
        metrics=metrics,
        queues=queues,
        pending_recovery_seconds=0.0,
    )
    await broker.start()
    return broker, namespace


async def _close_broker(broker: Broker, namespace: str | None) -> None:
    await broker.close()
    if namespace is None:
        return
    from redis.asyncio import Redis

    cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
    try:
        keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
        if keys:
            await cleanup.delete(*keys)
    finally:
        await cleanup.aclose()


@pytest.mark.asyncio
async def test_submit_interceptor_injects_metadata_before_serialization(
    backend_name: str,
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    middleware = Middleware()
    observed_before_submit: list[dict[str, Any]] = []

    def inject_trace(request: SubmitRequest) -> SubmitRequest:
        # Caller metadata is preserved and exposed read-only to the interceptor.
        with pytest.raises(TypeError):
            request.metadata["mutated"] = True  # type: ignore[index]
        updated_meta = dict(request.metadata or {})
        updated_meta["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        updated_meta["tenant"] = "acme"
        return replace(request, metadata=updated_meta)

    def record_before_submit(message: TaskMessage) -> None:
        observed_before_submit.append(dict(message.metadata))

    middleware.add_submit_interceptor(inject_trace)
    middleware.add("before_submit", record_before_submit)

    caller_metadata = {"source": "api"}
    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=middleware)
    try:
        submitted = await broker.submit(
            queue="jobs",
            payload={"kind": "order"},
            metadata=caller_metadata,
        )
        assert caller_metadata == {"source": "api"}
        assert observed_before_submit == [
            {
                "source": "api",
                "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                "tenant": "acme",
            }
        ]
        inspected = await broker.inspect_message(submitted.message_id)
        assert inspected is not None
        assert inspected.metadata == observed_before_submit[0]

        delivery: TaskDelivery = await asyncio.wait_for(
            broker.consumer("jobs").__anext__(), timeout=2.0
        )
        assert delivery.message.metadata == observed_before_submit[0]
        await delivery.ack()
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_submit_interceptor_chaining_blocking_and_submit_many_atomicity(
    backend_name: str,
    tmp_path: Path,
) -> None:
    middleware = Middleware(fail_fast=False)
    order: list[str] = []

    def first_enrich(request: SubmitRequest) -> SubmitRequest:
        order.append(f"first:{request.payload['id']}")
        meta = dict(request.metadata or {})
        meta["step"] = [1]
        return replace(request, metadata=meta)

    async def second_passthrough(_request: SubmitRequest) -> None:
        order.append("second")
        await asyncio.sleep(0)

    async def third_validate_and_enrich(request: SubmitRequest) -> SubmitRequest:
        order.append("third")
        if request.payload.get("reject"):
            raise ValidationError("blocked by submit interceptor")
        meta = dict(request.metadata or {})
        meta["step"] = [*meta.get("step", []), 3]
        return replace(request, metadata=meta)

    middleware.add_submit_interceptor(first_enrich)
    middleware.add_submit_interceptor(second_passthrough)
    middleware.add_submit_interceptor(third_validate_and_enrich)

    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=middleware)
    try:
        # 1. Single submit blocked even when fail_fast=False.
        with pytest.raises(ValidationError, match="blocked by submit interceptor"):
            await broker.submit(queue="jobs", payload={"id": "blocked", "reject": True})
        assert (await broker.inspect("jobs")).submitted_total == 0
        assert order == ["first:blocked", "second", "third"]

        # 2. Atomic batch aborted cleanly when second item is rejected.
        order.clear()
        with pytest.raises(ValidationError, match="blocked by submit interceptor"):
            await broker.submit_many(
                [
                    SubmitRequest(queue="jobs", payload={"id": "a1"}),
                    SubmitRequest(queue="jobs", payload={"id": "a2", "reject": True}),
                ],
                atomic=True,
            )
        assert (await broker.inspect("jobs")).submitted_total == 0

        # 3. Non-atomic batch isolates rejection to item 1; items 0 & 2 persist with metadata.
        batch_results = await broker.submit_many(
            [
                SubmitRequest(queue="jobs", payload={"id": "n0"}),
                SubmitRequest(queue="jobs", payload={"id": "n1", "reject": True}),
                SubmitRequest(queue="jobs", payload={"id": "n2"}),
            ],
            atomic=False,
        )
        assert [item.index for item in batch_results] == [0, 1, 2]
        assert batch_results[0].accepted and batch_results[0].result is not None
        assert isinstance(batch_results[1].error, ValidationError)
        assert batch_results[2].accepted and batch_results[2].result is not None
        assert (await broker.inspect("jobs")).submitted_total == 2

        msg0 = await broker.inspect_message(batch_results[0].result.message_id)
        msg2 = await broker.inspect_message(batch_results[2].result.message_id)
        assert msg0 is not None and msg0.metadata == {"step": [1, 3]}
        assert msg2 is not None and msg2.metadata == {"step": [1, 3]}

        # 4. Atomic batch & submit_from also persist interceptor-enriched metadata.
        atomic_results = await broker.submit_many(
            [
                SubmitRequest(queue="jobs", payload={"id": "b1"}),
                SubmitRequest(queue="jobs", payload={"id": "b2"}),
            ],
            atomic=True,
        )
        assert len(atomic_results) == 2
        b1 = await broker.inspect_message(atomic_results[0].message_id)
        assert b1 is not None and b1.metadata == {"step": [1, 3]}

        cloned = await broker.submit_from(b1, payload={"id": "cloned"})
        cloned_msg = await broker.inspect_message(cloned.message_id)
        assert cloned_msg is not None and cloned_msg.metadata == {"step": [1, 3]}
    finally:
        await _close_broker(broker, namespace)


@dataclass(frozen=True)
class _JobPayload:
    item_id: str


@pytest.mark.asyncio
async def test_around_handle_onion_order_decoded_context_and_contextvars_isolation(
    backend_name: str,
    tmp_path: Path,
) -> None:
    trace_var: ContextVar[str] = ContextVar("taskqx_test_trace", default="unset")
    tenant_var: ContextVar[str] = ContextVar("taskqx_test_tenant", default="unset")
    middleware = Middleware()

    def inject_submit_meta(request: SubmitRequest) -> SubmitRequest:
        meta = dict(request.metadata or {})
        meta["trace_id"] = f"trace-{request.payload.item_id}"
        return replace(request, metadata=meta)

    middleware.add_submit_interceptor(inject_submit_meta)

    events_by_item: dict[str, list[str]] = {}
    observed_contexts: list[tuple[str, str, str, int, Any]] = []

    async def outer_mw(ctx: HandleContext, call_next: HandleNext) -> None:
        assert isinstance(ctx.message.payload, _JobPayload)
        item_id = ctx.message.payload.item_id
        events_by_item.setdefault(item_id, []).append("outer:enter")
        token = trace_var.set(str(ctx.metadata["trace_id"]))
        try:
            await call_next()
        finally:
            trace_var.reset(token)
            events_by_item[item_id].append("outer:exit")

    async def inner_mw(ctx: HandleContext, call_next: HandleNext) -> None:
        item_id = ctx.message.payload.item_id
        events_by_item[item_id].append("inner:enter")
        assert trace_var.get() == f"trace-{item_id}"
        try:
            await call_next()
        finally:
            events_by_item[item_id].append("inner:exit")

    async def worker_mw(ctx: HandleContext, call_next: HandleNext) -> None:
        item_id = ctx.message.payload.item_id
        events_by_item[item_id].append("worker:enter")
        token = tenant_var.set(f"tenant-{item_id}")
        try:
            await call_next()
        finally:
            tenant_var.reset(token)
            events_by_item[item_id].append("worker:exit")

    middleware.add_around_handle(outer_mw)
    middleware.add_around_handle(inner_mw)

    both_started = asyncio.Event()
    in_flight = 0
    release = asyncio.Event()

    async def handler(message: TaskMessage) -> None:
        nonlocal in_flight
        item_id = message.payload.item_id
        events_by_item[item_id].append("handler")
        observed_contexts.append(
            (item_id, trace_var.get(), tenant_var.get(), message.max_attempts, type(message.payload))
        )
        in_flight += 1
        if in_flight == 2:
            both_started.set()
        await release.wait()

    extra_interceptor: AroundHandleInterceptor = worker_mw
    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=middleware)
    try:
        worker = broker.worker(
            "jobs",
            handler,
            concurrency=2,
            payload_type=_JobPayload,
            options=ConsumerOptions(poll_interval=0.002),
            around_handle=[extra_interceptor],
        )
        await worker.start()
        try:
            await broker.submit(queue="jobs", payload=_JobPayload(item_id="a"))
            await broker.submit(queue="jobs", payload=_JobPayload(item_id="b"))
            await asyncio.wait_for(both_started.wait(), timeout=2.0)
            release.set()
            for _ in range(300):
                if (await broker.inspect("jobs")).acked_total == 2:
                    break
                await asyncio.sleep(0.005)
            assert (await broker.inspect("jobs")).acked_total == 2
        finally:
            await worker.close()

        assert trace_var.get() == "unset"
        assert tenant_var.get() == "unset"
        for item_id in ("a", "b"):
            assert events_by_item[item_id] == [
                "outer:enter",
                "inner:enter",
                "worker:enter",
                "handler",
                "worker:exit",
                "inner:exit",
                "outer:exit",
            ]
        assert sorted(observed_contexts) == [
            ("a", "trace-a", "tenant-a", 3, _JobPayload),
            ("b", "trace-b", "tenant-b", 3, _JobPayload),
        ]
    finally:
        await _close_broker(broker, namespace)


class _CustomDomainError(Exception):
    pass


async def _wait_for_counts(
    broker: Broker, queue: str, *, acked: int, dead_letters: int
) -> None:
    for _ in range(400):
        stats = await broker.inspect(queue)
        if stats.acked_total == acked and stats.dead_letters == dead_letters:
            return
        await asyncio.sleep(0.005)
    raise AssertionError(f"queue {queue!r} did not reach expected stats")


@pytest.mark.asyncio
async def test_around_handle_preserves_retry_reject_and_cleanup_on_errors(
    backend_name: str,
    tmp_path: Path,
) -> None:
    ctx_var: ContextVar[str] = ContextVar("taskqx_err_ctx", default="clean")
    seen_errors: list[tuple[str, int, str]] = []
    cleanup_count = 0

    middleware = Middleware()

    async def observer_interceptor(
        ctx: HandleContext, call_next: HandleNext
    ) -> None:
        nonlocal cleanup_count
        token = ctx_var.set(ctx.message_id)
        try:
            await call_next()
        except BaseException as exc:
            seen_errors.append(
                (ctx.message.payload["kind"], ctx.attempt, type(exc).__name__)
            )
            raise
        finally:
            ctx_var.reset(token)
            cleanup_count += 1

    async def translator_interceptor(
        ctx: HandleContext, call_next: HandleNext
    ) -> None:
        if ctx.message.payload["kind"] == "pre_reject":
            raise RejectMessage("blocked by around_handle")
        try:
            await call_next()
        except _CustomDomainError as exc:
            raise RejectMessage(f"translated: {exc}") from exc

    middleware.add_around_handle(observer_interceptor)

    attempts: dict[str, int] = {}

    async def handler(message: TaskMessage) -> None:
        kind = message.payload["kind"]
        attempts[kind] = attempts.get(kind, 0) + 1
        assert ctx_var.get() == message.id
        if kind == "retry_then_ok" and attempts[kind] == 1:
            raise RetryableError("transient")
        if kind == "direct_reject":
            raise RejectMessage("bad message")
        if kind == "translated":
            raise _CustomDomainError("invalid domain rule")
        if kind == "unhandled_exhausts":
            raise RuntimeError("boom")

    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=middleware)
    try:
        runner = asyncio.create_task(
            broker.run(
                "jobs",
                handler,
                retry_policy=RetryPolicy.fixed(delay=0.005, max_attempts=2),
                options=ConsumerOptions(poll_interval=0.002),
                around_handle=[translator_interceptor],
            )
        )
        try:
            await broker.submit(queue="jobs", payload={"kind": "retry_then_ok"})
            await broker.submit(queue="jobs", payload={"kind": "direct_reject"})
            await broker.submit(queue="jobs", payload={"kind": "translated"})
            await broker.submit(queue="jobs", payload={"kind": "pre_reject"})
            await broker.submit(queue="jobs", payload={"kind": "unhandled_exhausts"})
            await _wait_for_counts(broker, "jobs", acked=1, dead_letters=4)
        finally:
            runner.cancel()
            with pytest.raises(asyncio.CancelledError):
                await runner

        assert ctx_var.get() == "clean"
        # 2 attempts for retry_then_ok + 1 direct_reject + 1 translated + 1 pre_reject + 2 unhandled_exhausts = 7
        assert cleanup_count == 7
        assert ("retry_then_ok", 1, "RetryableError") in seen_errors
        assert ("direct_reject", 1, "RejectMessage") in seen_errors
        assert ("translated", 1, "RejectMessage") in seen_errors
        assert ("pre_reject", 1, "RejectMessage") in seen_errors
        assert ("unhandled_exhausts", 1, "RuntimeError") in seen_errors
        assert ("unhandled_exhausts", 2, "RuntimeError") in seen_errors

        letters = await broker.admin.list_dead_letters("jobs")
        by_kind = {letter.message.payload["kind"]: letter for letter in letters}
        assert by_kind["direct_reject"].source == "reject"
        assert by_kind["translated"].source == "reject"
        assert by_kind["pre_reject"].source == "reject"
        assert by_kind["unhandled_exhausts"].source == "retry_limit"
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_around_handle_observes_payload_decoding_error_and_dead_letters(
    backend_name: str,
    tmp_path: Path,
) -> None:
    middleware = Middleware()
    middleware.add_submit_interceptor(
        lambda req: replace(req, metadata={**(req.metadata or {}), "trace": "poison"})
    )
    observed: list[tuple[str, Any, str]] = []
    cleaned = False

    async def capture(ctx: HandleContext, call_next: HandleNext) -> None:
        nonlocal cleaned
        try:
            await call_next()
        except PayloadDecodingError as exc:
            observed.append((ctx.queue, ctx.metadata.get("trace"), type(exc).__name__))
            raise
        finally:
            cleaned = True

    middleware.add_around_handle(capture)

    async def handler(_message: TaskMessage) -> None:
        raise AssertionError("handler should not run on poison payload")

    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=middleware)
    try:
        worker = broker.worker(
            "jobs",
            handler,
            payload_type=_JobPayload,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await broker.submit(queue="jobs", payload={"item_id": 123})
            await _wait_for_counts(broker, "jobs", acked=0, dead_letters=1)
        finally:
            await worker.close()

        assert cleaned is True
        assert observed == [("jobs", "poison", "PayloadDecodingError")]
        letters = await broker.admin.list_dead_letters("jobs")
        assert len(letters) == 1
        assert letters[0].reason == "poison_payload"
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_around_handle_preserves_handler_timeout_and_cancellation_no_fake_ack(
    backend_name: str,
    tmp_path: Path,
) -> None:
    ctx_var: ContextVar[str] = ContextVar("taskqx_timeout_ctx", default="none")
    timeout_observed: list[str] = []
    timeout_cleaned = False

    async def timeout_mw(ctx: HandleContext, call_next: HandleNext) -> None:
        nonlocal timeout_cleaned
        token = ctx_var.set(ctx.message_id)
        try:
            await call_next()
        except HandlerTimeoutError as exc:
            timeout_observed.append(type(exc).__name__)
            raise
        finally:
            ctx_var.reset(token)
            timeout_cleaned = True

    broker, namespace = await _open_broker(backend_name, tmp_path)
    try:
        async def hang(_message: TaskMessage) -> None:
            await asyncio.Event().wait()

        worker = broker.worker(
            "jobs",
            hang,
            handler_timeout=0.03,
            options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
            around_handle=[timeout_mw],
        )
        await worker.start()
        try:
            await broker.submit(queue="jobs", payload={"case": "timeout"}, max_attempts=1)
            await _wait_for_counts(broker, "jobs", acked=0, dead_letters=1)
        finally:
            await worker.close()

        assert timeout_observed == ["HandlerTimeoutError"]
        assert timeout_cleaned is True
        assert ctx_var.get() == "none"

        # Now verify shutdown cancellation cleans up around_handle and never fakes ACK.
        cancel_events: list[str] = []
        started = asyncio.Event()

        async def cancel_mw(ctx: HandleContext, call_next: HandleNext) -> None:
            token = ctx_var.set(ctx.message_id)
            cancel_events.append("enter")
            try:
                await call_next()
            except asyncio.CancelledError:
                cancel_events.append("cancelled")
                raise
            finally:
                ctx_var.reset(token)
                cancel_events.append("exit")

        async def slow_handler(_message: TaskMessage) -> None:
            started.set()
            await asyncio.Event().wait()

        cancel_worker = broker.worker(
            "cancel-jobs",
            slow_handler,
            options=ConsumerOptions(lease_seconds=0.02, poll_interval=0.002),
            around_handle=[cancel_mw],
        )
        await cancel_worker.start()
        submitted = await broker.submit(queue="cancel-jobs", payload={"case": "cancel"})
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await cancel_worker.close(timeout=0.02)

        assert cancel_events == ["enter", "cancelled", "exit"]
        assert ctx_var.get() == "none"
        stats = await broker.inspect("cancel-jobs")
        assert stats.acked_total == 0

        await asyncio.sleep(0.04)
        recovered: TaskDelivery = await asyncio.wait_for(
            broker.consumer("cancel-jobs").__anext__(), timeout=2.0
        )
        assert recovered.message.id == submitted.message_id
        assert recovered.attempt == 2
        await recovered.ack()
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_legacy_middleware_hooks_and_lease_lost_isolation_remain_compatible(
    backend_name: str,
    tmp_path: Path,
) -> None:
    class _MetricsRecorder:
        def __init__(self) -> None:
            self.counters: dict[str, int] = {}

        async def increment(self, name: str, value: int = 1, **labels: str) -> None:
            del labels
            self.counters[name] = self.counters.get(name, 0) + value

        async def observe(self, name: str, value: float, **labels: str) -> None:
            del name, value, labels

    metrics = _MetricsRecorder()
    middleware = Middleware(fail_fast=False)
    events: list[BrokerEvent] = []
    before_submits: list[dict[str, Any]] = []
    after_acks: list[str] = []

    def broken_hook(*_args: Any) -> None:
        raise RuntimeError("legacy hook failed")

    middleware.add("before_submit", lambda msg: before_submits.append(dict(msg.metadata)))
    middleware.add("after_submit", broken_hook)
    middleware.add(
        "after_ack",
        lambda delivery, _reason: after_acks.append(delivery.message.id),
    )
    middleware.add("event", events.append)
    middleware.add_submit_interceptor(
        lambda req: replace(req, metadata={**(req.metadata or {}), "compat": "yes"})
    )

    around_calls = 0

    async def count_around(_ctx: HandleContext, call_next: HandleNext) -> None:
        nonlocal around_calls
        around_calls += 1
        await call_next()

    middleware.add_around_handle(count_around)

    broker, namespace = await _open_broker(
        backend_name, tmp_path, middleware=middleware, metrics=metrics
    )
    try:
        # 1. Legacy fail_fast=False hook failures do not abort submission or ACK.
        first = await broker.submit(queue="jobs", payload={"n": 1})
        assert before_submits == [{"compat": "yes"}]

        # 2. Simulate LeaseLostError while around_handle is active; worker must survive.
        second_started = asyncio.Event()
        second_release = asyncio.Event()
        handled_ids: list[str] = []

        async def handler(message: TaskMessage) -> None:
            handled_ids.append(message.id)
            if message.payload["n"] == 1:
                second_started.set()
                await second_release.wait()

        worker = broker.worker(
            "jobs",
            handler,
            concurrency=1,
            options=ConsumerOptions(lease_seconds=0.02, poll_interval=0.002),
            heartbeat_seconds=10.0,
        )
        await worker.start()
        try:
            await asyncio.wait_for(second_started.wait(), timeout=2.0)
            await asyncio.sleep(0.05)
            # Reclaim message 1 before releasing first delivery so first delivery loses lease.
            reclaimed: TaskDelivery = await asyncio.wait_for(
                broker.consumer("jobs", options=ConsumerOptions(lease_seconds=5.0)).__anext__(),
                timeout=2.0,
            )
            assert reclaimed.message.id == first.message_id
            await reclaimed.ack()

            second_release.set()
            await broker.submit(queue="jobs", payload={"n": 2})
            await _wait_for_counts(broker, "jobs", acked=2, dead_letters=0)
        finally:
            await worker.close()

        assert metrics.counters.get("lease_lost_total") == 1
        assert around_calls == 2
        assert len(handled_ids) == 2
        assert any(evt.name == "submitted" for evt in events)
        assert reclaimed.message.id in after_acks
    finally:
        await _close_broker(broker, namespace)

    # 3. Legacy fail_fast=True still raises on read-only hook failures.
    strict_mw = Middleware(fail_fast=True)
    strict_mw.add("before_submit", broken_hook)
    with pytest.raises(RuntimeError, match="legacy hook failed"):
        await strict_mw.emit("before_submit")


@pytest.mark.asyncio
async def test_interceptor_validation_constructor_and_worker_registration(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValidationError):
        Middleware(submit_interceptors="not-iterable")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        Middleware(submit_interceptors=[123])  # type: ignore[list-item]
    with pytest.raises(ValidationError):
        Middleware(around_handle="not-iterable")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        Middleware(around_handle=[123])  # type: ignore[list-item]

    mw = Middleware()
    assert mw.has_hooks("event") is False
    mw.add("event", lambda _evt: None)
    assert mw.has_hooks("event") is True
    assert mw.has_hooks("before_submit") is False
    with pytest.raises(ValidationError):
        mw.add_submit_interceptor("bad")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        mw.add_around_handle("bad")  # type: ignore[arg-type]

    def submit_hook_fn(req: SubmitRequest) -> SubmitRequest:
        return replace(req, metadata={**(req.metadata or {}), "k": "v"})

    async def around_hook_fn(_ctx: HandleContext, nxt: HandleNext) -> None:
        await nxt()

    submit_hook: SubmitInterceptor = submit_hook_fn
    around_hook: AroundHandleInterceptor = around_hook_fn
    configured = Middleware(
        submit_interceptors=[submit_hook], around_handle=[around_hook]
    )
    assert configured.submit_interceptors == (submit_hook,)
    assert configured.around_handle_interceptors == (around_hook,)

    bad_return_mw = Middleware()
    bad_return_mw.add_submit_interceptor(lambda _req: {"not": "SubmitRequest"})  # type: ignore[arg-type, return-value]

    bad_meta_mw = Middleware()
    bad_meta_mw.add_submit_interceptor(
        lambda req: replace(req, metadata="invalid-metadata")  # type: ignore[arg-type]
    )

    async with SQLiteBroker(
        tmp_path / "bad-return.db", middleware=bad_return_mw
    ) as broker:
        with pytest.raises(ValidationError, match="SubmitRequest"):
            await broker.submit(queue="jobs", payload={})

    async with SQLiteBroker(
        tmp_path / "bad-meta.db", middleware=bad_meta_mw
    ) as broker:
        with pytest.raises(ValidationError, match="Mapping"):
            await broker.submit(queue="jobs", payload={})

    closed_calls = 0

    def record_if_called(req: SubmitRequest) -> SubmitRequest:
        nonlocal closed_calls
        closed_calls += 1
        return req

    closed_mw = Middleware(submit_interceptors=[record_if_called])
    closed_broker = SQLiteBroker(tmp_path / "closed.db", middleware=closed_mw)
    await closed_broker.start()
    await closed_broker.close()
    with pytest.raises(BrokerClosedError):
        await closed_broker.submit(queue="jobs", payload={})
    assert closed_calls == 0

    async with SQLiteBroker(tmp_path / "worker-reg.db") as broker:
        with pytest.raises(ValidationError):
            broker.worker("jobs", lambda _: None, around_handle="bad")  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            broker.worker("jobs", lambda _: None, around_handle=[123])  # type: ignore[list-item]

        events: list[str] = []

        def sync_wrapper(ctx: HandleContext, call_next: HandleNext) -> Awaitable[None]:
            events.append(f"sync:{ctx.queue}")
            return call_next()

        worker = broker.worker(
            "jobs",
            lambda msg: events.append(f"handle:{msg.payload['v']}"),
            options=ConsumerOptions(poll_interval=0.002),
        )
        worker.add_around_handle(sync_wrapper)
        assert worker.around_handle_interceptors == (sync_wrapper,)

        await worker.start()
        try:
            with pytest.raises(ValidationError):
                worker.add_around_handle(sync_wrapper)
            await broker.submit(queue="jobs", payload={"v": 1})
            for _ in range(200):
                if (await broker.inspect("jobs")).acked_total == 1:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()
        with pytest.raises(ValidationError):
            worker.add_around_handle(sync_wrapper)
        assert events == ["sync:jobs", "handle:1"]


@pytest.mark.asyncio
async def test_explicit_delivery_ack_retry_reject_with_submit_interceptor_metadata(
    backend_name: str,
    tmp_path: Path,
) -> None:
    middleware = Middleware()
    middleware.add_submit_interceptor(
        lambda req: replace(req, metadata={**(req.metadata or {}), "injected": "meta"})
    )
    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=middleware)
    try:
        await broker.submit(queue="jobs", payload={"step": 1}, max_attempts=3)
        first: TaskDelivery = await asyncio.wait_for(
            broker.consumer("jobs").__anext__(), timeout=2.0
        )
        assert first.message.metadata == {"injected": "meta"}
        assert await first.retry(reason="explicit retry") is FinishOutcome.RETRIED

        second: TaskDelivery = await asyncio.wait_for(
            broker.consumer("jobs").__anext__(), timeout=2.0
        )
        assert second.attempt == 2
        assert second.message.metadata == {"injected": "meta"}
        assert await second.reject(reason="explicit reject") is FinishOutcome.DEAD_LETTERED

        letters = await broker.admin.list_dead_letters("jobs")
        assert len(letters) == 1
        assert letters[0].message.metadata == {"injected": "meta"}
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_worker_handles_minimal_broker_without_middleware_attribute(
    tmp_path: Path,
) -> None:
    async with SQLiteBroker(tmp_path / "minimal-proxy.db") as inner:
        class _MinimalBroker:
            def consumer(
                self,
                queue: str,
                *,
                consumer_id: str | None = None,
                options: ConsumerOptions | None = None,
            ) -> TaskConsumer:
                return inner.consumer(queue, consumer_id=consumer_id, options=options)

        proxy = cast(TaskBroker, _MinimalBroker())
        seen: list[dict[str, Any]] = []

        async def handler(msg: TaskMessage) -> None:
            seen.append(msg.payload)

        worker = TaskWorker(
            proxy,
            "jobs",
            handler,
            concurrency=1,
            options=ConsumerOptions(poll_interval=0.002),
        )
        await worker.start()
        try:
            await inner.submit(queue="jobs", payload={"ok": True})
            for _ in range(200):
                if (await inner.inspect("jobs")).acked_total == 1:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()
        assert seen == [{"ok": True}]


@pytest.mark.asyncio
async def test_submit_interceptor_restricts_updates_to_metadata_only(
    backend_name: str,
    tmp_path: Path,
) -> None:
    base_expires = datetime(2030, 1, 1, tzinfo=timezone.utc)
    base_request = SubmitRequest(
        queue="jobs",
        payload={"ok": True},
        metadata={"caller": "v1"},
        dedup_key="dk",
        dedup_scope="ds",
        dedup_ttl=timedelta(seconds=60),
        expires_at=base_expires,
        max_attempts=3,
        workflow_id="wf-1",
        parent_id="p-1",
        delay=timedelta(seconds=1),
        payload_type=None,
        payload_schema_name="custom.Schema",
        payload_schema_version="1",
        priority=0,
        rate_limit_key="rl-1",
    )

    forbidden_changes: list[tuple[str, dict[str, Any]]] = [
        ("queue", {"queue": "other"}),
        ("payload", {"payload": {"ok": False}}),
        ("dedup_key", {"dedup_key": "dk-2"}),
        ("dedup_scope", {"dedup_scope": "ds-2"}),
        ("dedup_ttl", {"dedup_ttl": timedelta(seconds=120)}),
        ("expires_at", {"expires_at": base_expires + timedelta(minutes=1)}),
        ("expires_at", {"expires_at": base_expires.replace(tzinfo=None)}),
        ("max_attempts", {"max_attempts": 5}),
        ("workflow_id", {"workflow_id": "wf-2"}),
        ("parent_id", {"parent_id": "p-2"}),
        ("delay", {"delay": timedelta(seconds=5)}),
        ("payload_type", {"payload_type": _JobPayload}),
        ("payload_schema_name", {"payload_schema_name": "other.Schema"}),
        ("payload_schema_version", {"payload_schema_version": "2"}),
        ("priority", {"priority": 10}),
        ("priority", {"priority": False}),
        ("rate_limit_key", {"rate_limit_key": "rl-2"}),
    ]

    for field_name, overrides in forbidden_changes:
        def _mutate(req: SubmitRequest, *, kw: dict[str, Any] = overrides) -> SubmitRequest:
            return replace(req, **kw)

        mw = Middleware(submit_interceptors=[_mutate])
        with pytest.raises(ValidationError, match=field_name):
            await mw.apply_submit_interceptors(base_request)

    # Verify end-to-end rejection through SQLiteBroker & RedisBroker leaves queue empty.
    broker_mw = Middleware(
        submit_interceptors=[lambda req: replace(req, priority=req.priority + 1)]
    )
    broker, namespace = await _open_broker(backend_name, tmp_path, middleware=broker_mw)
    try:
        with pytest.raises(ValidationError, match="priority"):
            await broker.submit(queue="jobs", payload={"n": 1})
        assert (await broker.inspect("jobs")).submitted_total == 0
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_submit_interceptor_runs_after_parameter_validation_and_before_serialization(
    backend_name: str,
    tmp_path: Path,
) -> None:
    calls = 0
    middleware = Middleware()

    def enrich(request: SubmitRequest) -> SubmitRequest:
        nonlocal calls
        calls += 1
        return replace(request, metadata={**(request.metadata or {}), "enriched": True})

    middleware.add_submit_interceptor(enrich)

    broker, namespace = await _open_broker(
        backend_name,
        tmp_path,
        middleware=middleware,
        queues={"capped": QueueConfig(max_payload_bytes=16)},
    )
    try:
        invalid_requests: list[SubmitRequest] = [
            SubmitRequest(queue="bad queue", payload={"x": 1}),
            SubmitRequest(queue="jobs", payload={"x": 1}, priority=True),  # type: ignore[arg-type]
            SubmitRequest(queue="jobs", payload={"x": 1}, rate_limit_key=""),
            SubmitRequest(queue="jobs", payload={"x": 1}, delay=timedelta(seconds=-1)),
            SubmitRequest(
                queue="jobs",
                payload={"x": 1},
                expires_at=datetime(2030, 1, 1),  # noqa: DTZ001
            ),
            SubmitRequest(
                queue="jobs",
                payload={"x": 1},
                dedup_key="k",
                dedup_scope="s",
                dedup_ttl=timedelta(0),
            ),
            SubmitRequest(queue="jobs", payload={"x": 1}, dedup_key="only-key"),
            SubmitRequest(queue="jobs", payload={"x": 1}, max_attempts=0),
            SubmitRequest(queue="capped", payload={"text": "exceeds-16-bytes-limit"}),
            SubmitRequest(queue="jobs", payload={"bad": object()}),
            SubmitRequest(
                queue="jobs",
                payload={"wrong": 1},
                payload_type=_JobPayload,
            ),
            SubmitRequest(
                queue="jobs",
                payload={"x": 1},
                metadata="not-a-mapping",  # type: ignore[arg-type]
            ),
            SubmitRequest(
                queue="jobs",
                payload={"x": 1},
                metadata={"bad": object()},
            ),
        ]

        for bad_req in invalid_requests:
            with pytest.raises(ValidationError):
                await broker.submit(bad_req)
        assert calls == 0

        # Atomic batch validates all items before running submit interceptors on any item.
        with pytest.raises(ValidationError):
            await broker.submit_many(
                [
                    SubmitRequest(queue="jobs", payload={"ok": True}),
                    SubmitRequest(queue="jobs", payload={"ok": True}, max_attempts=0),
                ],
                atomic=True,
            )
        assert calls == 0
        assert (await broker.inspect("jobs")).submitted_total == 0

        # Non-atomic batch skips interceptors on invalid items and runs them on valid items.
        mixed = await broker.submit_many(
            [
                SubmitRequest(queue="jobs", payload={"ok": 1}),
                SubmitRequest(queue="jobs", payload={"ok": 2}, priority=False),  # type: ignore[arg-type]
                SubmitRequest(queue="jobs", payload={"ok": 3}),
            ],
            atomic=False,
        )
        assert calls == 2
        assert mixed[0].accepted and mixed[0].result is not None
        assert isinstance(mixed[1].error, ValidationError)
        assert mixed[2].accepted and mixed[2].result is not None

        persisted0 = await broker.inspect_message(mixed[0].result.message_id)
        persisted2 = await broker.inspect_message(mixed[2].result.message_id)
        assert persisted0 is not None and persisted0.metadata == {"enriched": True}
        assert persisted2 is not None and persisted2.metadata == {"enriched": True}
    finally:
        await _close_broker(broker, namespace)


@pytest.mark.asyncio
async def test_around_handle_swallowing_timeout_cannot_forge_ack(
    tmp_path: Path,
) -> None:
    broker = SQLiteBroker(tmp_path / "timeout-swallow.db")
    await broker.start()
    try:
        async def swallowing_interceptor(
            _ctx: HandleContext, call_next: HandleNext
        ) -> None:
            try:
                await call_next()
            except HandlerTimeoutError:
                return

        broker.middleware.add_around_handle(swallowing_interceptor)
        await broker.submit(queue="jobs", payload={"task": "hang"}, max_attempts=1)

        async def hanging_handler(_msg: TaskMessage) -> None:
            await asyncio.sleep(5.0)

        worker = broker.worker(
            "jobs",
            hanging_handler,
            concurrency=1,
            handler_timeout=0.03,
            retry_policy=RetryPolicy(max_attempts=1),
            options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
        )
        await worker.start()
        try:
            for _ in range(300):
                if (await broker.inspect("jobs")).dead_letters == 1:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()

        stats = await broker.inspect("jobs")
        assert stats.acked_total == 0
        assert stats.dead_letters == 1
    finally:
        await broker.close()


@pytest.mark.asyncio
async def test_around_handle_rejects_duplicate_call_next(tmp_path: Path) -> None:
    broker = SQLiteBroker(tmp_path / "double-call-next.db")
    await broker.start()
    try:
        handler_calls = 0

        async def double_calling_interceptor(
            _ctx: HandleContext, call_next: HandleNext
        ) -> None:
            await call_next()
            await call_next()

        broker.middleware.add_around_handle(double_calling_interceptor)
        await broker.submit(queue="jobs", payload={"task": "once"}, max_attempts=1)

        async def handler(_msg: TaskMessage) -> None:
            nonlocal handler_calls
            handler_calls += 1

        worker = broker.worker(
            "jobs",
            handler,
            concurrency=1,
            retry_policy=RetryPolicy(max_attempts=1),
            options=ConsumerOptions(lease_seconds=1.0, poll_interval=0.002),
        )
        await worker.start()
        try:
            for _ in range(300):
                if (await broker.inspect("jobs")).dead_letters == 1:
                    break
                await asyncio.sleep(0.005)
        finally:
            await worker.close()

        assert handler_calls == 1
        stats = await broker.inspect("jobs")
        assert stats.acked_total == 0
        assert stats.dead_letters == 1
    finally:
        await broker.close()
