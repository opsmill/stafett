"""Delivery without a broker."""

import asyncio
from collections.abc import Sequence
from typing import ClassVar

from .plugins import MULTIPLE_SERVERS, Delivery


class DatabaseDelivery(Delivery):
    """Wakes up requests in the same process.

    Another server process finds the run at its next regular check of the database.
    """

    capabilities: ClassVar[frozenset[str]] = frozenset({MULTIPLE_SERVERS})

    def __init__(self) -> None:
        self._waiting: dict[asyncio.Future[None], frozenset[str]] = {}
        self._announced: set[str] = set()

    async def ready(self, queue: str, run_id: str) -> None:
        """Wake up one request that waits for this queue."""
        for future, queues in self._waiting.items():
            if queue in queues and not future.done():
                future.set_result(None)
                return
        # Nobody waits now. The next request must not wait, because it may have read the database
        # just before this run was saved.
        self._announced.add(queue)

    async def wait(self, queues: Sequence[str], timeout: float) -> None:  # noqa: ASYNC109 - part of the protocol
        """Return when a run may be ready, or after `timeout` seconds."""
        announced = self._announced.intersection(queues)
        if announced:
            self._announced -= announced
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiting[future] = frozenset(queues)
        try:
            await asyncio.wait([future], timeout=timeout)
        finally:
            del self._waiting[future]
