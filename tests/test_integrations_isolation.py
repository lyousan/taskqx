"""Optional extra isolation and lazy-import guard tests."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

_SRC_DIR = str(Path(__file__).resolve().parents[1] / "src")


def _run_python(script: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = _SRC_DIR
    return subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def test_base_import_loads_zero_prometheus_or_opentelemetry_modules() -> None:
    proc = _run_python(
        """
import sys
import taskqx

loaded = [
    name
    for name in sys.modules
    if name == "prometheus_client"
    or name.startswith("prometheus_client.")
    or name == "opentelemetry"
    or name.startswith("opentelemetry.")
]
assert loaded == [], f"unexpected optional modules loaded: {loaded!r}"
assert "PrometheusMetricsSink" in taskqx.__all__
assert "OpenTelemetryMiddleware" in taskqx.__all__
assert "OpenTelemetryMetricsSink" in taskqx.__all__
try:
    _ = taskqx.nonexistent_symbol
except AttributeError:
    pass
else:
    raise AssertionError("expected AttributeError for unknown attribute")
"""
    )
    assert proc.returncode == 0, proc.stderr


def test_core_works_without_extras_and_missing_extras_raise_clear_hints() -> None:
    proc = _run_python(
        """
import asyncio
import importlib.abc
import sys


class BlockOptionalExtras(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if (
            fullname == "prometheus_client"
            or fullname.startswith("prometheus_client.")
            or fullname == "opentelemetry"
            or fullname.startswith("opentelemetry.")
        ):
            raise ModuleNotFoundError(f"blocked optional dependency: {fullname}", name=fullname)
        return None


sys.meta_path.insert(0, BlockOptionalExtras())

import taskqx
from taskqx import SQLiteBroker


async def run_core() -> None:
    async with SQLiteBroker() as broker:
        await broker.submit(queue="jobs", payload={"ok": True})
        delivery = await broker.consumer("jobs").__anext__()
        await delivery.ack()
        assert (await broker.inspect("jobs")).acked_total == 1


asyncio.run(run_core())

for stmt in (
    "from taskqx import PrometheusMetricsSink",
    "from taskqx.integrations.prometheus import PrometheusMetricsSink",
):
    try:
        exec(stmt, {})
    except ImportError as exc:
        assert "taskqx[prometheus]" in str(exc), f"{stmt}: {exc}"
    else:
        raise AssertionError(f"{stmt} did not fail without prometheus_client")

for stmt in (
    "from taskqx import OpenTelemetryMiddleware",
    "from taskqx import OpenTelemetryMetricsSink",
    "from taskqx.integrations.otel import OpenTelemetryMiddleware",
    "from taskqx.integrations.otel import OpenTelemetryMetricsSink",
):
    try:
        exec(stmt, {})
    except ImportError as exc:
        assert "taskqx[otel]" in str(exc), f"{stmt}: {exc}"
    else:
        raise AssertionError(f"{stmt} did not fail without opentelemetry")
"""
    )
    assert proc.returncode == 0, proc.stderr
    assert pytest is not None
