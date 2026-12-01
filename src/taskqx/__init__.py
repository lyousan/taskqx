"""Taskqx：独立、可嵌入、异步优先的任务消息框架。"""

from importlib import import_module
from typing import TYPE_CHECKING, Any

from .broker import (
    RedisBroker,
    RedisStringDedupSubmissionStore,
    RedisSubmissionStore,
    SQLiteBroker,
    SQLiteSubmissionStore,
)
from .capabilities import BackendCapabilities, DedupGuarantee, SubmissionCapabilities
from .config import AutoCleanupConfig, QueueConfig, RateLimitConfig
from .consistency import (
    ConsistencyIssue,
    ConsistencyReport,
    KeyspaceMigrationReport,
    RepairReport,
)
from .errors import (
    BrokerClosedError,
    HandlerTimeoutError,
    LeaseLostError,
    PayloadDecodingError,
    QueueFullError,
    RejectMessage,
    RetryableError,
    SerializerUnavailableError,
    TaskqxError,
    UnsupportedCapabilityError,
    ValidationError,
)
from .health import HealthCheck, HealthReport
from .middleware import (
    AroundHandleInterceptor,
    HandleContext,
    HandleNext,
    Middleware,
    SubmitInterceptor,
)
from .observability import (
    BrokerEvent,
    EventSink,
    GaugeMetricsSink,
    MetricsSink,
    TaskqxEvent,
)
from .payloads import PayloadSchema
from .protocols import SubmissionStore, TaskBroker, TaskConsumer, TaskDelivery
from .retry import ExponentialBackoff, FixedBackoff, ImmediateBackoff, RetryPolicy
from .scheduler import BackendScheduler
from .serialization import JsonSerializer, Serializer, SerializerRegistry
from .types import (
    AdminBatchResult,
    BatchSubmitItemResult,
    CancelResult,
    ConsumerOptions,
    DeadLetter,
    ExpiredMessage,
    FinishOutcome,
    MessageState,
    MessageStatus,
    MessageSummary,
    Page,
    QueueStats,
    SubmitDecision,
    SubmitRequest,
    SubmitResult,
    TaskMessage,
)
from .worker import QueueSchedulingPolicy, QueueSpec, QueueTarget, TaskWorker

if TYPE_CHECKING:
    from .integrations.otel import OpenTelemetryMetricsSink, OpenTelemetryMiddleware
    from .integrations.prometheus import PrometheusMetricsSink

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "PrometheusMetricsSink": (".integrations.prometheus", "PrometheusMetricsSink"),
    "OpenTelemetryMiddleware": (".integrations.otel", "OpenTelemetryMiddleware"),
    "OpenTelemetryMetricsSink": (".integrations.otel", "OpenTelemetryMetricsSink"),
}

__all__ = [
    "AdminBatchResult",
    "AroundHandleInterceptor",
    "AutoCleanupConfig",
    "BackendCapabilities",
    "BackendScheduler",
    "BatchSubmitItemResult",
    "BrokerClosedError",
    "BrokerEvent",
    "CancelResult",
    "ConsistencyIssue",
    "ConsistencyReport",
    "ConsumerOptions",
    "DeadLetter",
    "DedupGuarantee",
    "EventSink",
    "ExpiredMessage",
    "ExponentialBackoff",
    "FinishOutcome",
    "FixedBackoff",
    "GaugeMetricsSink",
    "HandleContext",
    "HandleNext",
    "HandlerTimeoutError",
    "HealthCheck",
    "HealthReport",
    "ImmediateBackoff",
    "JsonSerializer",
    "KeyspaceMigrationReport",
    "LeaseLostError",
    "MessageState",
    "MessageStatus",
    "MessageSummary",
    "MetricsSink",
    "Middleware",
    "OpenTelemetryMetricsSink",
    "OpenTelemetryMiddleware",
    "Page",
    "PayloadDecodingError",
    "PayloadSchema",
    "PrometheusMetricsSink",
    "QueueConfig",
    "QueueFullError",
    "QueueSchedulingPolicy",
    "QueueSpec",
    "QueueStats",
    "QueueTarget",
    "RateLimitConfig",
    "RedisBroker",
    "RedisStringDedupSubmissionStore",
    "RedisSubmissionStore",
    "RejectMessage",
    "RepairReport",
    "RetryPolicy",
    "RetryableError",
    "SQLiteBroker",
    "SQLiteSubmissionStore",
    "Serializer",
    "SerializerRegistry",
    "SerializerUnavailableError",
    "SubmissionCapabilities",
    "SubmissionStore",
    "SubmitDecision",
    "SubmitInterceptor",
    "SubmitRequest",
    "SubmitResult",
    "TaskBroker",
    "TaskConsumer",
    "TaskDelivery",
    "TaskMessage",
    "TaskWorker",
    "TaskqxError",
    "TaskqxEvent",
    "UnsupportedCapabilityError",
    "ValidationError",
]


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    module = import_module(module_name, __name__)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value
