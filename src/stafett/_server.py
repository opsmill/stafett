"""The server part: its lifecycle, its maintenance loops and the requests that wait."""

import asyncio
import logging
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel
from starlette.requests import Request

from ._engine import EVENTS_SIGNAL, SCHEDULES_SIGNAL, Engine, Registry, Session, run_signal
from ._errors import ConfigurationError, PermissionDeniedError
from ._models import Run, RunUpdate, Settings
from ._protocol import Assignment, ClaimRequest
from .plugins import IN_PROCESS_IDENTITY, MULTIPLE_SERVERS, Delivery, Storage, WorkerAuth, WorkerIdentity

logger = logging.getLogger(__name__)

Action = Literal["view", "start", "cancel", "resolve", "manage"]

_RETENTION_INTERVAL_SECONDS = 3600


@dataclass(frozen=True, slots=True)
class AccessRequest:
    """A request of a user that the application allows or refuses."""

    request: Request
    """The HTTP request, for example with the user that the application's middleware identified."""
    action: Action
    task: str | None = None
    """Name of the task, except for the action `manage`."""
    run: Run | None = None
    """The run, for the actions `view`, `cancel` and `resolve`."""


Authorize = Callable[[AccessRequest], bool | Awaitable[bool]]


class Server:
    """Connects the engine with the plugins, and runs what must happen regularly."""

    def __init__(
        self,
        registry: Registry,
        *,
        storage: Storage,
        delivery: Delivery,
        worker_auth: WorkerAuth | None,
        authorize: Authorize | None,
        settings: Settings,
        clock: Callable[[], datetime],
        context_model: type[BaseModel] | None,
    ) -> None:
        if settings.server_processes > 1:
            for plugin in (storage, delivery):
                if MULTIPLE_SERVERS not in plugin.capabilities:
                    raise ConfigurationError(f"{type(plugin).__name__} supports one server process only")
        self.storage = storage
        self.delivery = delivery
        self.worker_auth = worker_auth
        self.authorize = authorize
        self.settings = settings
        self.engine = Engine(registry, storage, delivery, settings, clock, context_model)
        self.internal_token = secrets.token_urlsafe(32)
        self.is_running = False
        self._stopped_workers: set[str] = set()
        self._loops: list[asyncio.Task[None]] = []
        if worker_auth is not None:
            worker_auth.bind(storage, clock)

    # Lifecycle

    async def start(self, *, maintenance: bool = True) -> None:
        """Check the database and start the maintenance loops."""
        await self.storage.check()
        await self.engine.save_code_triggers()
        await self.delivery.start()
        self.is_running = True
        if maintenance:
            interval = self.settings.maintenance_interval_seconds
            self._loops = [
                asyncio.create_task(self._loop("recovery", self._recover, lambda: _constant(interval))),
                asyncio.create_task(
                    self._loop("events", self.engine.process_events, lambda: _constant(interval), EVENTS_SIGNAL)
                ),
                asyncio.create_task(
                    self._loop("schedules", self.engine.start_due_schedules, self._until_schedule, SCHEDULES_SIGNAL)
                ),
                asyncio.create_task(
                    self._loop(
                        "retention", self.engine.delete_old_records, lambda: _constant(_RETENTION_INTERVAL_SECONDS)
                    )
                ),
            ]

    async def stop(self) -> None:
        """Stop the maintenance loops."""
        self.is_running = False
        for loop in self._loops:
            loop.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)
        self._loops = []
        await self.delivery.stop()

    async def _loop(
        self,
        name: str,
        work: Callable[[], Awaitable[object]],
        interval: Callable[[], Awaitable[float]],
        signal: str | None = None,
    ) -> None:
        with self.engine.signals.listen(signal or name) as listener:
            while True:
                try:
                    await work()
                    seconds = await interval()
                except Exception:
                    # The database can be unavailable for some time. The loop must continue afterwards.
                    logger.exception("The %s loop failed and will be repeated", name)
                    await asyncio.sleep(self.settings.maintenance_interval_seconds)
                    continue
                await listener.wait(seconds)

    async def _recover(self) -> None:
        await self.engine.recover_lost_runs()
        await self.engine.fail_late_runs()

    async def _until_schedule(self) -> float:
        interval = self.settings.maintenance_interval_seconds
        next_at = await self.engine.next_schedule_time()
        if next_at is None:
            return interval
        seconds = (next_at - self.engine.clock()).total_seconds()
        # A schedule that is still due could not be processed, for example because of a database error.
        return min(seconds if seconds > 0 else self.settings.poll_interval_seconds, interval)

    async def maintain(self) -> None:
        """Do once what the maintenance loops do regularly."""
        await self._recover()
        await self.engine.start_due_schedules()
        await self.engine.process_events()

    # Workers

    async def authenticate_worker(self, headers: Mapping[str, str]) -> WorkerIdentity | None:
        """Return the identity of a worker, or None to refuse the request."""
        if secrets.compare_digest(
            headers.get("authorization", "").encode(), f"Internal {self.internal_token}".encode()
        ):
            return WorkerIdentity(name=IN_PROCESS_IDENTITY, events=None)
        if self.worker_auth is None:
            return None
        return await self.worker_auth.authenticate(headers)

    async def claim(
        self,
        identity: WorkerIdentity,
        request: ClaimRequest,
        may_continue: Callable[[], Awaitable[bool]],
    ) -> Assignment | None:
        """Wait for a run and give it to a worker."""
        for queue in request.queues:
            if not identity.may_use_queue(queue):
                raise PermissionDeniedError(f"Worker {identity.name!r} may not use queue {queue!r}")
        await self.engine.register_worker(
            identity,
            request.worker_id,
            name=request.name,
            queues=request.queues,
            tasks=request.tasks,
            version=request.version,
            slots=request.slots,
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + request.wait
        while self.is_running and request.worker_id not in self._stopped_workers:
            assignment = await self.engine.claim(identity, request.worker_id, request.queues, request.tasks)
            remaining = deadline - loop.time()
            if assignment is not None or remaining <= 0:
                return assignment
            await self.delivery.wait(request.queues, min(remaining, self.settings.poll_interval_seconds))
            # During the wait, the worker can disconnect or lose its permission.
            if not await may_continue() or await self.engine.is_worker_stopped(request.worker_id):
                return None
        return None

    async def stop_worker(self, identity: WorkerIdentity, worker_id: str) -> None:
        """Record that a worker stopped, and end its request for work."""
        await self.engine.stop_worker(identity, worker_id)
        if identity.name == IN_PROCESS_IDENTITY:
            self._stopped_workers.add(worker_id)

    async def start_child_in_session(
        self,
        run: Run,
        key: str,
        task: str,
        inputs: dict[str, Any],
        start_within: timedelta | None,
        session: Session,
    ) -> Run:
        """Start a child of a run of the worker in this process, in the transaction of the application."""
        identity = WorkerIdentity(name=IN_PROCESS_IDENTITY, events=None)
        return await self.engine.start_child(
            identity, run.id, run.attempt, key, task, inputs, start_within, session=session
        )

    async def wait_for_child(
        self,
        identity: WorkerIdentity,
        run_id: str,
        attempt: int,
        child_id: str,
        seconds: float,
        disconnected: Callable[[], bool],
    ) -> Run:
        """Return a child when it finishes, when the time is over or when the worker is gone."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + seconds
        with self.engine.signals.listen(run_signal(run_id)) as listener:
            while True:
                child = await self.engine.get_child(identity, run_id, attempt, child_id)
                remaining = deadline - loop.time()
                if child.state.finished or remaining <= 0 or disconnected() or not self.is_running:
                    return child
                await listener.wait(min(remaining, self.settings.poll_interval_seconds))

    # Users

    async def wait(self, run_id: str, seconds: float | None) -> Run:
        """Return a run when it finishes. Raise `TimeoutError` when the time is over."""
        async with asyncio.timeout(seconds):
            with self.engine.signals.listen(run_signal(run_id)) as listener:
                while True:
                    run = await self.engine.get_run(run_id)
                    if run.state.finished:
                        return run
                    await listener.wait(self.settings.poll_interval_seconds)

    async def follow(self, run_id: str, after: int = 0) -> AsyncGenerator[RunUpdate]:
        """Yield the run at once, then after each change, until it is finished. Leave out logs up to `after`."""
        last_log = after
        previous: tuple[Run, list[Run]] | None = None
        with self.engine.signals.listen(run_signal(run_id)) as listener:
            while True:
                run = await self.engine.get_run(run_id)
                children = await self.engine.get_children(run_id)
                # The logs are read after the run, so a finished run has all its logs.
                logs = await self.engine.get_logs(run_id, after=last_log)
                if logs or previous != (run, children):
                    yield RunUpdate(run=run, logs=logs, children=children)
                    previous = (run, children)
                    last_log = logs[-1].id if logs else last_log
                    continue  # Something can have changed while the caller used the update.
                if run.state.finished:
                    return
                await listener.wait(self.settings.poll_interval_seconds)


async def _constant(value: float) -> float:
    return value
