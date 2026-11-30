"""跨 backend 测试共享的测试替身。"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any

from taskqx.broker.redis_calls import redis_cluster_slot


class CrossSlotEnforcingProxy:
    """Proxy enforcing Redis Cluster single-slot rules on multi-key commands."""

    def __init__(self, client: Any) -> None:
        self._client = client

    @staticmethod
    def _assert_single_slot(command: str, keys: tuple[Any, ...]) -> None:
        if len(keys) <= 1:
            return
        slots = {redis_cluster_slot(str(key)) for key in keys}
        if len(slots) > 1:
            from redis.exceptions import ResponseError

            raise ResponseError(
                f"CROSSSLOT Keys in request don't hash to the same slot ({command}): {keys!r}"
            )

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        self._assert_single_slot("EVAL", keys_and_args[:numkeys])
        return await self._client.eval(script, numkeys, *keys_and_args)

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        self._assert_single_slot("EVALSHA", keys_and_args[:numkeys])
        return await self._client.evalsha(sha, numkeys, *keys_and_args)

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[Any, Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        self._assert_single_slot("XREADGROUP", tuple(streams.keys()))
        return await self._client.xreadgroup(
            groupname, consumername, streams, *args, **kwargs
        )

    async def mget(self, keys: Any, *args: Any) -> Any:
        all_keys = (keys, *args) if isinstance(keys, (str, bytes)) else (*keys, *args)
        self._assert_single_slot("MGET", all_keys)
        return await self._client.mget(keys, *args)

    async def exists(self, *keys: Any) -> Any:
        self._assert_single_slot("EXISTS", keys)
        return await self._client.exists(*keys)

    async def unlink(self, *keys: Any) -> Any:
        self._assert_single_slot("UNLINK", keys)
        return await self._client.unlink(*keys)

    async def delete(self, *keys: Any) -> Any:
        self._assert_single_slot("DEL", keys)
        return await self._client.delete(*keys)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


async def cleanup_redis_namespaces(
    namespaces: Iterable[str],
    *,
    url: str = "redis://127.0.0.1:6379/2",
) -> None:
    """Unlink both standalone and Cluster hash-tagged Redis keys for test namespaces."""
    ns_list = [ns for ns in namespaces if ns]
    if not ns_list:
        return
    from redis.asyncio import Redis

    cleanup = Redis.from_url(url, decode_responses=True)
    try:
        for ns in ns_list:
            for pattern in (f"{ns}:*", f"{{{ns}:queue:*}}:*"):
                keys = [key async for key in cleanup.scan_iter(match=pattern)]
                if keys:
                    await cleanup.unlink(*keys)
    finally:
        await cleanup.aclose()


class BinaryJsonSerializer:
    """产生非 UTF-8 bytes，验证 backend 不假定 serializer 输出文本。"""

    name = "binary-json"
    version = "7"

    def dumps(self, value: object) -> bytes:
        return b"\xff" + json.dumps(value, separators=(",", ":")).encode()

    def loads(self, payload: bytes) -> object:
        assert payload.startswith(b"\xff")
        return json.loads(payload[1:].decode())
