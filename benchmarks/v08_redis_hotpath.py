"""Reproducible Redis concurrent-consume and claim hot-path benchmark (#8)."""

from __future__ import annotations

import argparse
import asyncio
import time
from datetime import timedelta
from typing import Any
from uuid import uuid4

from taskqx import ConsumerOptions, RedisBroker, SubmitRequest, TaskMessage


class _CountingRedis:
    """Minimal command-counting proxy over an async Redis client."""

    def __init__(self, client: Any) -> None:
        self._client = client
        self.total_commands = 0
        self.counts: dict[str, int] = {}

    def reset(self) -> None:
        self.total_commands = 0
        self.counts.clear()

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._client, name)
        if not callable(target) or name in {"aclose", "close"}:
            return target

        async def wrapped(*args: Any, **kwargs: Any) -> Any:
            self.total_commands += 1
            self.counts[name] = self.counts.get(name, 0) + 1
            return await target(*args, **kwargs)

        return wrapped


async def _measure_idle_poll_baseline(
    proxy: _CountingRedis,
    namespace: str,
    *,
    concurrency: int,
    duration: float,
    poll_interval: float,
) -> dict[str, float]:
    broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=True,
        inline_maintenance_interval=0,
    )
    await broker.start()
    consumers = [
        broker.consumer(
            "idle-baseline",
            options=ConsumerOptions(poll_interval=poll_interval),
        )
        for _ in range(concurrency)
    ]
    for c in consumers:
        await c.start()
    proxy.reset()
    stop = False

    async def poll_one(consumer: Any) -> None:
        while not stop:
            await broker._claim(
                consumer.queue, consumer.consumer_id, consumer.options.lease_seconds
            )
            await asyncio.sleep(poll_interval)

    tasks = [asyncio.create_task(poll_one(c)) for c in consumers]
    await asyncio.sleep(duration)
    stop = True
    await asyncio.gather(*tasks)
    for c in consumers:
        await c.close()
    await broker.close()
    return {
        "commands": float(proxy.total_commands),
        "commands_per_sec": proxy.total_commands / duration,
    }


async def _measure_idle_worker(
    proxy: _CountingRedis,
    namespace: str,
    *,
    concurrency: int,
    duration: float,
    poll_interval: float,
    inline_maintenance: bool,
) -> dict[str, float]:
    broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=inline_maintenance,
        blocking_read_timeout=timedelta(seconds=5),
    )
    await broker.start()

    async def noop(_msg: TaskMessage) -> None:
        pass

    worker = broker.worker(
        f"idle-{'inline' if inline_maintenance else 'decoupled'}",
        noop,
        concurrency=concurrency,
        options=ConsumerOptions(poll_interval=poll_interval),
    )
    await worker.start()
    proxy.reset()
    await asyncio.sleep(duration)
    await worker.close()
    cmds = proxy.total_commands
    await broker.close()
    return {
        "commands": float(cmds),
        "commands_per_sec": cmds / duration,
    }


async def _measure_drain(
    proxy: _CountingRedis,
    namespace: str,
    *,
    queue: str,
    count: int,
    concurrency: int,
    inline_maintenance: bool,
    inline_maintenance_interval: float | timedelta = timedelta(milliseconds=50),
    use_worker: bool = True,
) -> dict[str, float]:
    done = asyncio.Event()
    acked = 0

    class _AckCounterSink:
        async def emit(self, event: Any) -> None:
            nonlocal acked
            if getattr(event, "event_name", None) == "acked":
                acked += 1
                if acked >= count:
                    done.set()

    broker = RedisBroker(
        proxy,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        inline_maintenance=inline_maintenance,
        inline_maintenance_interval=inline_maintenance_interval,
        blocking_read_timeout=timedelta(seconds=5),
        event_sink=_AckCounterSink() if use_worker else None,
    )
    await broker.start()
    await broker.submit_many(
        [SubmitRequest(queue=queue, payload={"idx": idx}) for idx in range(count)]
    )
    proxy.reset()
    started = time.perf_counter()
    if use_worker:
        async def handler(_msg: TaskMessage) -> None:
            return None

        worker = broker.worker(queue, handler, concurrency=concurrency)
        await worker.start()
        await asyncio.wait_for(done.wait(), timeout=30.0)
        elapsed = time.perf_counter() - started
        cmds = proxy.total_commands
        await worker.close()
    else:
        remaining = count

        async def drain_one() -> None:
            nonlocal remaining
            consumer = broker.consumer(
                queue, options=ConsumerOptions(poll_interval=0.001)
            )
            await consumer.start()
            try:
                while remaining > 0:
                    remaining -= 1
                    delivery = await consumer.__anext__()
                    await delivery.ack()
            finally:
                await consumer.close()

        await asyncio.gather(*(drain_one() for _ in range(min(concurrency, count))))
        elapsed = time.perf_counter() - started
        cmds = proxy.total_commands
    await broker.close()
    return {
        "seconds": elapsed,
        "msg_per_sec": count / elapsed,
        "commands": float(cmds),
        "commands_per_msg": cmds / count,
    }


async def main_async(
    redis_url: str, *, count: int, concurrency: int, idle_seconds: float
) -> None:
    from redis.asyncio import Redis

    namespace = f"taskqx-v08-bench-{uuid4()}"
    client = Redis.from_url(redis_url, decode_responses=True)
    proxy = _CountingRedis(client)
    try:
        idle_baseline = await _measure_idle_poll_baseline(
            proxy,
            namespace,
            concurrency=concurrency,
            duration=idle_seconds,
            poll_interval=0.005,
        )
        idle_inline = await _measure_idle_worker(
            proxy,
            namespace,
            concurrency=concurrency,
            duration=idle_seconds,
            poll_interval=0.005,
            inline_maintenance=True,
        )
        idle_decoupled = await _measure_idle_worker(
            proxy,
            namespace,
            concurrency=concurrency,
            duration=idle_seconds,
            poll_interval=0.005,
            inline_maintenance=False,
        )
        drain_baseline = await _measure_drain(
            proxy,
            namespace,
            queue="drain-baseline",
            count=count,
            concurrency=concurrency,
            inline_maintenance=True,
            inline_maintenance_interval=0,
            use_worker=False,
        )
        drain_inline = await _measure_drain(
            proxy,
            namespace,
            queue="drain-inline",
            count=count,
            concurrency=concurrency,
            inline_maintenance=True,
            use_worker=True,
        )
        drain_decoupled = await _measure_drain(
            proxy,
            namespace,
            queue="drain-decoupled",
            count=count,
            concurrency=concurrency,
            inline_maintenance=False,
            use_worker=True,
        )
        for label, values in (
            ("idle_baseline_unthrottled", idle_baseline),
            ("idle_worker_shared_inline", idle_inline),
            ("idle_worker_shared_decoupled", idle_decoupled),
            ("drain_baseline_consumers", drain_baseline),
            ("drain_worker_shared_inline", drain_inline),
            ("drain_worker_shared_decoupled", drain_decoupled),
        ):
            print(
                label,
                " ".join(f"{name}={value:.2f}" for name, value in values.items()),
            )
    finally:
        keys = [key async for key in client.scan_iter(match=f"{namespace}:*")]
        if keys:
            await client.unlink(*keys)
        await client.aclose()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/2")
    parser.add_argument("--count", type=int, default=1_000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--idle-seconds", type=float, default=0.25)
    args = parser.parse_args()
    asyncio.run(
        main_async(
            args.redis_url,
            count=args.count,
            concurrency=args.concurrency,
            idle_seconds=args.idle_seconds,
        )
    )


if __name__ == "__main__":
    main()
