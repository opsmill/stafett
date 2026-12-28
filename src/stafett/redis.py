"""Delivery through Redis. Install it with `stafett[redis]`."""

import asyncio
import logging
from collections.abc import Sequence
from typing import ClassVar

from redis.asyncio import Redis
from redis.exceptions import RedisError

from .plugins import MULTIPLE_SERVERS, Delivery

logger = logging.getLogger(__name__)

_MAX_ANNOUNCEMENTS = 1_000
_KEEP_SECONDS = 3_600
# The start of a run waits for Redis at most this long.
_READY_SECONDS = 2


class RedisDelivery(Delivery):
    """Wakes up requests in every server process through one Redis list for each queue.

    Redis contains run identifiers only. When it stops or loses its data, runs start at the next
    regular check of the database.
    """

    capabilities: ClassVar[frozenset[str]] = frozenset({MULTIPLE_SERVERS})

    def __init__(self, url: str, prefix: str = "stafett:") -> None:
        self._url = url
        self._prefix = prefix
        self._client: Redis | None = None

    async def start(self) -> None:
        """Create the client. It connects when it is first used, so Redis can be unavailable."""
        self._client = Redis.from_url(self._url)

    async def stop(self) -> None:
        """Close the connections."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _key(self, queue: str) -> str:
        return f"{self._prefix}ready:{queue}"

    async def ready(self, queue: str, run_id: str) -> None:
        """Add the run to the list of its queue."""
        if self._client is None:
            return
        try:
            async with asyncio.timeout(_READY_SECONDS), self._client.pipeline(transaction=True) as pipeline:
                pipeline.rpush(self._key(queue), run_id)
                pipeline.ltrim(self._key(queue), -_MAX_ANNOUNCEMENTS, -1)
                pipeline.expire(self._key(queue), _KEEP_SECONDS)
                await pipeline.execute()
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Redis did not accept run %s. The database check will find it: %s", run_id, exc)

    async def wait(self, queues: Sequence[str], timeout: float) -> None:  # noqa: ASYNC109 - part of the protocol
        """Return when Redis announces a run, or after `timeout` seconds."""
        if self._client is None or not queues:
            await asyncio.sleep(timeout)
            return
        try:
            async with asyncio.timeout(timeout):
                await self._client.blpop([self._key(queue) for queue in queues], timeout=timeout)
        except TimeoutError:
            return
        except (RedisError, OSError) as exc:
            logger.warning("Redis is not available. Stafett checks the database instead: %s", exc)
            await asyncio.sleep(timeout)
