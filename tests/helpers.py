"""A server for tests, with direct access to the operations of a worker."""

import asyncio
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import aclosing, asynccontextmanager
from datetime import timedelta
from typing import Any

from pydantic import BaseModel

from stafett import Run, Settings, TaskApp
from stafett._protocol import Assignment
from stafett._server import Authorize, Server
from stafett.plugins import Delivery, Storage, WorkerAuth, WorkerIdentity
from stafett.testing import Clock

WORKER = WorkerIdentity(name="worker", events=None)
OTHER_WORKER = WorkerIdentity(name="other", events=None)

FAST: dict[str, Any] = {
    "report_interval_seconds": 0.05,
    "poll_interval_seconds": 0.05,
    "maintenance_interval_seconds": 0.05,
}


class Harness:
    """A running server. The test takes the place of the worker, or starts a real one."""

    def __init__(self, tasks: TaskApp[Any], server: Server, clock: Clock) -> None:
        self.tasks = tasks
        self.server = server
        self.engine = server.engine
        self.clock = clock

    async def claim(
        self, identity: WorkerIdentity = WORKER, *, queues: Sequence[str] = ("default",), confirm: bool = True
    ) -> Assignment | None:
        """Claim a run as a worker, and confirm it."""
        assignment = await self.engine.claim(identity, f"id-{identity.name}", queues, list(self.tasks.tasks))
        if assignment is not None and confirm:
            await self.engine.report(identity, assignment.run.id, assignment.run.attempt)
        return assignment

    async def claimed(self, identity: WorkerIdentity = WORKER, **options: Any) -> Run:  # noqa: ANN401
        """Claim a run that must exist."""
        assignment = await self.claim(identity, **options)
        assert assignment is not None
        return assignment.run

    async def until(self, run_id: str, condition: Callable[[Run], bool]) -> Run:
        """Follow a run until it meets a condition."""
        async with asyncio.timeout(10), aclosing(self.tasks.follow(run_id)) as updates:
            async for update in updates:
                if condition(update.run):
                    return update.run
        raise AssertionError(f"Run {run_id} finished without meeting the condition")

    async def lose_worker(self) -> None:
        """Let every lease expire."""
        self.clock.advance(timedelta(seconds=46))
        await self.engine.recover_lost_runs()

    async def settle(self) -> None:
        """Process events and schedules, and wait until no run is waiting or executing."""
        async with asyncio.timeout(20):
            while True:
                await self.server.maintain()
                statistics = await self.tasks.queue_statistics()
                if not any(queue.waiting or queue.running for queue in statistics):
                    return
                await asyncio.sleep(0.01)


@asynccontextmanager
async def running(
    tasks: TaskApp[Any],
    storage: Storage,
    clock: Clock,
    *,
    delivery: Delivery | None = None,
    worker_auth: WorkerAuth | None = None,
    authorize: Authorize | None = None,
    context_model: type[BaseModel] | None = None,
    maintenance: bool = False,
    **settings: Any,  # noqa: ANN401
) -> AsyncGenerator[Harness]:
    """Start a server."""
    tasks.configure(
        storage=storage,
        delivery=delivery,
        worker_auth=worker_auth,
        authorize=authorize,
        context_model=context_model,
        settings=Settings(**{**FAST, **settings}),
        clock=clock,
    )
    server = tasks._configured()
    await server.start(maintenance=maintenance)
    try:
        yield Harness(tasks, server, clock)
    finally:
        await server.stop()
