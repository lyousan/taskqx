"""Redis Sentinel topology tests: factory validation and failover recovery."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from taskqx import ConsumerOptions, RedisBroker, TaskMessage, ValidationError


class _RespSentinelServer:
    """Minimal asyncio RESP2 server speaking SENTINEL MASTERS for real Sentinel tests."""

    def __init__(self, service_name: str, master_port: int) -> None:
        self.service_name = service_name
        self.master_ip = "127.0.0.1"
        self.master_port = master_port
        self.master_flags = "master"
        self.query_count = 0
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._handle_client, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        self.port = int(sock.getsockname()[1])
        return self.port

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _read_command(self, reader: asyncio.StreamReader) -> list[str] | None:
        line = await reader.readline()
        if not line:
            return None
        if line.startswith(b"*"):
            count = int(line[1:].strip())
            parts: list[str] = []
            for _ in range(count):
                header = await reader.readline()
                if not header.startswith(b"$"):
                    return None
                length = int(header[1:].strip())
                data = await reader.readexactly(length)
                await reader.readexactly(2)  # CRLF
                parts.append(data.decode("utf-8", errors="replace"))
            return parts
        return line.decode("utf-8", errors="replace").strip().split()

    @staticmethod
    def _encode_bulk(value: str) -> bytes:
        raw = value.encode("utf-8")
        return b"$" + str(len(raw)).encode("ascii") + b"\r\n" + raw + b"\r\n"

    def _encode_masters_reply(self, *, resp3: bool) -> bytes:
        pairs = [
            ("name", self.service_name),
            ("ip", self.master_ip),
            ("port", str(self.master_port)),
            ("flags", self.master_flags),
            ("num-other-sentinels", "0"),
        ]
        items = b"".join(
            self._encode_bulk(k) + self._encode_bulk(v) for k, v in pairs
        )
        prefix = (
            f"%{len(pairs)}\r\n" if resp3 else f"*{len(pairs) * 2}\r\n"
        ).encode("ascii")
        return b"*1\r\n" + prefix + items

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        resp3 = False
        try:
            while True:
                cmd = await self._read_command(reader)
                if cmd is None:
                    return
                upper = [part.upper() for part in cmd]
                if upper[:2] == ["SENTINEL", "MASTERS"]:
                    self.query_count += 1
                    writer.write(self._encode_masters_reply(resp3=resp3))
                elif upper[0] == "HELLO":
                    resp3 = len(upper) > 1 and upper[1] == "3"
                    writer.write(
                        b"%2\r\n$5\r\nproto\r\n:3\r\n$4\r\nmode\r\n$8\r\nsentinel\r\n"
                        if resp3
                        else b"*4\r\n$5\r\nproto\r\n:2\r\n$4\r\nmode\r\n$8\r\nsentinel\r\n"
                    )
                elif upper[0] == "PING":
                    writer.write(b"+PONG\r\n")
                elif upper[0] in {"AUTH", "SELECT", "CLIENT"}:
                    writer.write(b"+OK\r\n")
                elif upper[0] == "QUIT":
                    writer.write(b"+OK\r\n")
                    await writer.drain()
                    return
                else:
                    writer.write(b"-ERR unknown command\r\n")
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            return
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


class _TcpForwardProxy:
    """TCP forwarder to real Redis supporting demote/READONLY and link-drop injection."""

    def __init__(self, target_host: str, target_port: int) -> None:
        self.target_host = target_host
        self.target_port = target_port
        self.accepting = True
        self.readonly_after_commands: int | None = None
        self.commands_seen = 0
        self.readonly_injected = 0
        self.readonly_event = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None
        self._active_writers: set[asyncio.StreamWriter] = set()
        self.port = 0

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = int(self._server.sockets[0].getsockname()[1])
        return self.port

    async def close(self) -> None:
        await self.drop_connections()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def drop_connections(self) -> None:
        for writer in list(self._active_writers):
            writer.close()
        await asyncio.sleep(0)

    async def _handle(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        if not self.accepting:
            client_writer.close()
            with contextlib.suppress(Exception):
                await client_writer.wait_closed()
            return
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                self.target_host, self.target_port
            )
        except OSError:
            client_writer.close()
            return
        self._active_writers.add(client_writer)
        self._active_writers.add(upstream_writer)

        async def client_to_upstream() -> None:
            with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
                while True:
                    data = await client_reader.read(65536)
                    if not data:
                        return
                    # Count RESP arrays sent after handshake to inject READONLY on demand.
                    if self.readonly_after_commands is not None and data.startswith(b"*"):
                        self.commands_seen += 1
                        if self.commands_seen > self.readonly_after_commands:
                            self.readonly_injected += 1
                            self.readonly_event.set()
                            client_writer.write(
                                b"-READONLY You can't write against a read only replica.\r\n"
                            )
                            await client_writer.drain()
                            return
                    upstream_writer.write(data)
                    await upstream_writer.drain()

        async def upstream_to_client() -> None:
            with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
                while True:
                    data = await upstream_reader.read(65536)
                    if not data:
                        return
                    client_writer.write(data)
                    await client_writer.drain()

        tasks = [
            asyncio.create_task(client_to_upstream()),
            asyncio.create_task(upstream_to_client()),
        ]
        try:
            _, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        finally:
            self._active_writers.discard(client_writer)
            self._active_writers.discard(upstream_writer)
            for writer in (client_writer, upstream_writer):
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()


@pytest.mark.asyncio
async def test_from_sentinel_validates_inputs_and_configures_sentinel_pool() -> None:
    pytest.importorskip("redis.asyncio.sentinel")
    from redis.asyncio.sentinel import SentinelConnectionPool

    with pytest.raises(ValidationError, match="sentinels"):
        RedisBroker.from_sentinel([], "mymaster")
    with pytest.raises(ValidationError, match="sentinels"):
        RedisBroker.from_sentinel("127.0.0.1:26379", "mymaster")  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="sentinels"):
        RedisBroker.from_sentinel([("127.0.0.1", 0)], "mymaster")
    with pytest.raises(ValidationError, match="sentinels"):
        RedisBroker.from_sentinel([("", 26379)], "mymaster")
    with pytest.raises(ValidationError, match="service_name"):
        RedisBroker.from_sentinel([("127.0.0.1", 26379)], "")
    with pytest.raises(ValidationError, match="decode_responses"):
        RedisBroker.from_sentinel(
            [("127.0.0.1", 26379)],
            "mymaster",
            connection_kwargs={"decode_responses": False},
        )
    with pytest.raises(ValidationError, match="min_other_sentinels"):
        RedisBroker.from_sentinel(
            [("127.0.0.1", 26379)],
            "mymaster",
            min_other_sentinels=-1,
        )

    namespace = f"taskqx-sentinel-cfg-{uuid4()}"
    broker = RedisBroker.from_sentinel(
        [("127.0.0.1", 26379), ("127.0.0.2", 26380)],
        "mymaster",
        db=2,
        password="secret",
        username="ops",
        min_other_sentinels=1,
        sentinel_kwargs={"socket_timeout": 0.5},
        connection_kwargs={"socket_timeout": 1.5, "health_check_interval": 10},
        namespace=namespace,
        default_max_attempts=5,
    )
    try:
        pool = broker._redis.connection_pool
        assert isinstance(pool, SentinelConnectionPool)
        assert pool.is_master is True
        assert pool.service_name == "mymaster"
        assert pool.connection_kwargs["db"] == 2
        assert pool.connection_kwargs["password"] == "secret"
        assert pool.connection_kwargs["username"] == "ops"
        assert pool.connection_kwargs["decode_responses"] is True
        assert pool.connection_kwargs["socket_timeout"] == 1.5
        assert pool.connection_kwargs["health_check_interval"] == 10
        sentinel = pool.sentinel_manager
        assert sentinel.min_other_sentinels == 1
        assert len(sentinel.sentinels) == 2
        assert sentinel.sentinel_kwargs == {"socket_timeout": 0.5}
        assert broker._namespace == namespace
        assert broker._default_max_attempts == 5
    finally:
        await broker.close()


@pytest.fixture
async def sentinel_topology() -> AsyncIterator[
    tuple[_RespSentinelServer, _TcpForwardProxy, _TcpForwardProxy]
]:
    pytest.importorskip("redis.asyncio.sentinel")
    primary = _TcpForwardProxy("127.0.0.1", 6379)
    failover = _TcpForwardProxy("127.0.0.1", 6379)
    primary_port = await primary.start()
    await failover.start()
    sentinel = _RespSentinelServer("taskqx-master", primary_port)
    await sentinel.start()
    try:
        yield sentinel, primary, failover
    finally:
        await sentinel.close()
        await primary.close()
        await failover.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_from_sentinel_worker_recovers_across_master_failover_without_losing_messages(
    sentinel_topology: tuple[_RespSentinelServer, _TcpForwardProxy, _TcpForwardProxy],
    caplog: pytest.LogCaptureFixture,
) -> None:
    from redis.asyncio import Redis

    sentinel, primary_proxy, failover_proxy = sentinel_topology
    namespace = f"taskqx-sentinel-failover-{uuid4()}"
    first_acked = asyncio.Event()
    all_acked = asyncio.Event()
    acked_ids: list[str] = []

    class _AckWatcher:
        async def emit(self, event: object) -> None:
            if getattr(event, "event_name", None) == "ack":
                acked_ids.append(str(getattr(event, "message_id", "")))
                if len(acked_ids) == 1:
                    first_acked.set()
                if len(acked_ids) == 3:
                    all_acked.set()

    broker = RedisBroker.from_sentinel(
        [("127.0.0.1", sentinel.port)],
        "taskqx-master",
        db=2,
        namespace=namespace,
        pending_recovery_seconds=0.0,
        event_sink=_AckWatcher(),
        connection_kwargs={"socket_timeout": 1.0, "socket_connect_timeout": 1.0},
    )
    caplog.set_level(logging.WARNING, logger="taskqx.worker")
    processed: list[int] = []

    async def handler(msg: TaskMessage) -> None:
        processed.append(int(msg.payload["seq"]))

    try:
        await broker.start()
        await broker.submit(queue="jobs", payload={"seq": 1})

        worker = broker.worker(
            "jobs",
            handler,
            concurrency=1,
            options=ConsumerOptions(lease_seconds=2.0, poll_interval=0.005),
        )
        runner = asyncio.create_task(worker.run())
        try:
            await asyncio.wait_for(first_acked.wait(), timeout=3.0)

            # Simulate Sentinel failover:
            # 1) Old master returns READONLY on next command and drops links.
            # 2) Brief Sentinel election gap (s_down/o_down -> MasterNotFoundError -> Worker backoff).
            # 3) Script cache flushed on promoted master (NOSCRIPT -> SCRIPT LOAD recovery).
            # 4) Sentinel switches master to failover_proxy.
            primary_proxy.readonly_after_commands = primary_proxy.commands_seen
            await asyncio.wait_for(primary_proxy.readonly_event.wait(), timeout=2.0)
            assert primary_proxy.readonly_injected >= 1
            sentinel.master_flags = "master,s_down,o_down"
            primary_proxy.accepting = False
            await primary_proxy.drop_connections()

            # Submit seq=2 and seq=3 directly to the backing Redis (as promoted replica state).
            direct = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
            try:
                await direct.script_flush()
                direct_broker = RedisBroker(direct, namespace=namespace)
                await direct_broker.submit(queue="jobs", payload={"seq": 2})
                await direct_broker.submit(queue="jobs", payload={"seq": 3})
            finally:
                await direct.aclose()

            # Allow worker backoff loop to hit failover errors before election completes.
            await asyncio.sleep(0.15)
            sentinel.master_port = failover_proxy.port
            sentinel.master_flags = "master"

            await asyncio.wait_for(all_acked.wait(), timeout=5.0)
            assert not runner.done()
        finally:
            await worker.close()
            await runner

        assert processed == [1, 2, 3]
        assert len(acked_ids) == 3
        stats = await broker.observe_queue("jobs")
        assert stats.submitted_total == 3
        assert stats.acked_total == 3
        assert (await broker.check_consistency("jobs")).consistent
        assert sentinel.query_count >= 2
        assert any(
            r.name == "taskqx.worker"
            and r.levelno == logging.WARNING
            and r.__dict__.get("action") == "claim"
            for r in caplog.records
        )
    finally:
        await broker.close()
        cleanup = Redis.from_url("redis://127.0.0.1:6379/2", decode_responses=True)
        try:
            keys = [key async for key in cleanup.scan_iter(match=f"{namespace}:*")]
            if keys:
                await cleanup.unlink(*keys)
        finally:
            await cleanup.aclose()
