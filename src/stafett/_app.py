"""TaskApp: what a developer uses to declare, configure, start and observe tasks."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from datetime import datetime, timedelta
from typing import Any, Concatenate, Generic, ParamSpec, TypeVar

import httpx
from pydantic import BaseModel
from starlette.types import ASGIApp

from ._context import ResourcesT, RunContext
from ._engine import CodeTrigger, Engine, Session
from ._errors import ConfigurationError, InvalidInputError, TaskDefinitionError
from ._http import Api
from ._models import (
    Attempt,
    Event,
    EventDetail,
    JSONData,
    LogRecord,
    MissedRule,
    QueueStatistics,
    Resolution,
    Run,
    RunState,
    RunTree,
    RunUpdate,
    Schedule,
    Settings,
    Trigger,
    WorkerInfo,
    WorkerLostRule,
    utc_now,
)
from ._rules import EventPattern, InputMapping, Recurrence
from ._server import Authorize, Server
from ._tasks import Queue, Task, TaskOptions, queue_names
from ._worker import InProcessTransport, Worker, headers, http_client
from .auth import WorkerTokens
from .delivery import DatabaseDelivery
from .plugins import Delivery, Storage, WorkerAuth

logger = logging.getLogger(__name__)

P = ParamSpec("P")
T = TypeVar("T")


def _log_worker_error(task: asyncio.Task[None]) -> None:
    if not task.cancelled() and (error := task.exception()) is not None:
        logger.critical("The worker of this process stopped, so its queues have no worker", exc_info=error)


class TaskApp(Generic[ResourcesT]):
    """The tasks and triggers of an application, and access to their runs.

    Args:
        lifespan: A function that returns an async context manager. A worker enters it once when it
            starts, and each task receives the value that it yields as `ctx.resources`.
    """

    def __init__(self, lifespan: Callable[[], AbstractAsyncContextManager[ResourcesT]] | None = None) -> None:
        self.tasks: dict[str, Task[Any, Any]] = {}
        self.triggers: dict[str, CodeTrigger] = {}
        self.queues: dict[str, Queue] = {}
        self._lifespan = lifespan
        self._server: Server | None = None
        self._api = Api(lambda: self._server)

    def resources(self) -> AbstractAsyncContextManager[Any]:
        """Return the context manager that supplies the resources of the tasks."""
        return nullcontext() if self._lifespan is None else self._lifespan()

    # Declarations

    def queue(self, name: str, *, priority: int = 0) -> Queue:
        """Declare a queue and its priority.

        When a worker serves several queues, it receives the runs of the queue with the highest priority
        first. The priorities of tasks and runs decide the order inside one queue. A queue that is not
        declared has the priority 0.

        Args:
            name: Name of the queue. Declare `default` to change the priority of the default queue.
            priority: Queues with a higher number are served first.
        """
        if name in self.queues:
            raise TaskDefinitionError(f"A queue named {name!r} is already declared")
        queue = Queue(name, priority)
        self.queues[name] = queue
        return queue

    def _add_queue(self, queue: Queue) -> None:
        known = self.queues.setdefault(queue.name, queue)
        if known != queue:
            raise TaskDefinitionError(
                f"Queue {queue.name!r} is declared with the priorities {known.priority} and {queue.priority}"
            )

    def task(
        self,
        *,
        name: str | None = None,
        queue: str | Queue = "default",
        timeout: float | None = None,
        retries: int = 0,
        retry_delay: float = 0,
        on_worker_lost: WorkerLostRule = "fail",
        concurrency: int | None = None,
        concurrency_key: str | None = None,
        priority: int = 0,
    ) -> Callable[[Callable[Concatenate[RunContext[ResourcesT], P], Awaitable[T]]], Task[P, T]]:
        """Declare an async function as a task.

        Args:
            name: Name of the task. The default is the name of the function.
            queue: Queue from which a worker receives the runs, from `TaskApp.queue` or its name.
            timeout: Seconds that one attempt can take, including the time that it waits for children.
            retries: How many times the task is executed again after it raises an error.
            retry_delay: Seconds before each retry.
            on_worker_lost: What happens when the worker disappears or stops during the run: `fail`,
                `retry` for a task that can be repeated safely, or `wait_for_operator`.
            concurrency: How many runs of this task can execute at once.
            concurrency_key: Name of an input. The limit then applies to each value of this input, and
                is 1 by default.
            priority: Among the runs of the same queue, those with a higher number start first.
        """
        if isinstance(queue, Queue):
            self._add_queue(queue)
        options = TaskOptions(
            queue=queue.name if isinstance(queue, Queue) else queue,
            timeout=timeout,
            retries=retries,
            retry_delay=retry_delay,
            on_worker_lost=on_worker_lost,
            concurrency=concurrency,
            concurrency_key=concurrency_key,
            priority=priority,
        )

        def declare(function: Callable[Concatenate[RunContext[ResourcesT], P], Awaitable[T]]) -> Task[P, T]:
            task_name = name or getattr(function, "__name__", "")
            if not task_name or len(task_name) > 200:
                raise TaskDefinitionError("The name of a task must have 1 to 200 characters")
            if task_name in self.tasks:
                raise TaskDefinitionError(f"A task named {task_name!r} is already declared")
            task: Task[P, T] = Task(function, task_name, options, self)
            self.tasks[task_name] = task
            return task

        return declare

    def trigger(
        self,
        pattern: EventPattern,
        *,
        start: Task[Any, Any],
        inputs: InputMapping | None = None,
        name: str | None = None,
    ) -> None:
        """Start a task when an event matches.

        Args:
            pattern: The events, from `on_event`.
            start: The task to start.
            inputs: The inputs of the task: a function of the event, or a mapping from each input to a
                value or to `from_event(...)`.
            name: Name of the trigger. The default is the event name and the task name.
        """
        trigger_name = name or f"{pattern.event}:{start.name}"
        if trigger_name in self.triggers:
            raise TaskDefinitionError(f"A trigger named {trigger_name!r} is already declared. Give it another name")
        self.triggers[trigger_name] = CodeTrigger(trigger_name, pattern, start, inputs or {})

    def include(self, other: "TaskApp[Any]") -> None:
        """Add the tasks, triggers and queues of another TaskApp. Its tasks keep their own resources.

        Both can declare the same queue, with the same priority.
        """
        for kind, own, added in (("task", self.tasks, other.tasks), ("trigger", self.triggers, other.triggers)):
            duplicates = own.keys() & added.keys()
            if duplicates:
                raise TaskDefinitionError(f"A {kind} named {min(duplicates)!r} is already declared")
        for queue in other.queues.values():
            self._add_queue(queue)
        self.tasks.update(other.tasks)
        self.triggers.update(other.triggers)

    # Configuration

    def configure(
        self,
        *,
        storage: Storage,
        delivery: Delivery | None = None,
        worker_auth: WorkerAuth | None = None,
        authorize: Authorize | None = None,
        settings: Settings | None = None,
        context_model: type[BaseModel] | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        """Connect the application with its database and its permissions.

        Args:
            storage: Where the state is saved, from `stafett.storage.SQLStorage`.
            delivery: How waiting workers learn about a new run. The default needs no broker.
            worker_auth: How remote workers are identified. Without it, only the worker inside the
                application process can connect.
            authorize: Decides which user can do what through the HTTP API. Without it, the HTTP API
                refuses every user.
            settings: Durations and limits.
            context_model: Pydantic model that validates the context of runs and events.
            clock: Returns the current time.
        """
        if self._server is not None and self._server.is_running:
            raise ConfigurationError("Stafett is already running")
        self._server = Server(
            self,
            storage=storage,
            delivery=delivery or DatabaseDelivery(),
            worker_auth=worker_auth,
            authorize=authorize,
            settings=settings or Settings(),
            clock=clock,
            context_model=context_model,
        )

    def asgi(self) -> ASGIApp:
        """Return the HTTP API for workers and users. Mount it in the application."""
        return self._api.app

    @asynccontextmanager
    async def running(
        self,
        *,
        worker: bool = True,
        queues: Sequence[str | Queue] = ("default",),
        slots: int = 10,
        grace_seconds: float = 10,
    ) -> AsyncGenerator[None]:
        """Run the server part. Use it in the lifespan of the application.

        Args:
            worker: Whether this process also executes tasks.
            queues: Queues of the worker in this process. It receives runs of these queues only, so name
                each queue that it must serve. Their priorities decide the order, not their position here.
            slots: How many runs the worker in this process executes at once.
            grace_seconds: How long runs can continue when the application stops.
        """
        server = self._configured()
        if server.is_running:
            raise ConfigurationError("Stafett is already running")
        await server.start()
        try:
            if worker:
                async with self.in_process_worker(queues=queues, slots=slots, grace_seconds=grace_seconds):
                    yield
            else:
                yield
        finally:
            await server.stop()

    @asynccontextmanager
    async def in_process_worker(
        self,
        *,
        queues: Sequence[str | Queue] = ("default",),
        slots: int = 10,
        grace_seconds: float = 10,
        resources: Mapping[Any, Any] | None = None,
    ) -> AsyncGenerator[Worker]:
        """Run a worker in this process. `running` calls it, so an application rarely needs it."""
        server = self._configured()
        async with httpx.AsyncClient(
            transport=InProcessTransport(self._api.app),
            base_url="http://stafett/",
            headers=headers(f"Internal {server.internal_token}"),
        ) as http:
            worker = Worker(
                self,
                http,
                queues=queues,
                slots=slots,
                name="in-process",
                resources=resources,
                start_child_in_session=server.start_child_in_session,
            )
            task = asyncio.create_task(worker.run(grace_seconds))
            ready = asyncio.create_task(worker.ready.wait())
            await asyncio.wait([task, ready], return_when=asyncio.FIRST_COMPLETED)
            ready.cancel()
            if task.done():
                await task  # Raise the error of the lifespan, so that the application does not start without a worker.
            task.add_done_callback(_log_worker_error)
            try:
                yield worker
            finally:
                worker.stop()
                await task

    async def work(
        self,
        server: str,
        *,
        token: str | Callable[[], str],
        queues: Sequence[str | Queue],
        slots: int = 10,
        name: str | None = None,
        grace_seconds: float = 30,
        stop: asyncio.Event | None = None,
    ) -> None:
        """Execute runs for a remote server, inside a program that also does other work.

        The command `stafett worker` does the same in a process of its own. The program does not call `configure`.

        Args:
            server: Address where the application mounts Stafett.
            token: The worker token, or a function that returns it. The function is called for each request,
                so a program can read a token that changes, for example from a file. A new token must have the
                same worker name, because the server compares the name with the one that received the run.
            queues: Queues from which the worker receives runs.
            slots: How many runs the worker executes at once.
            name: Name of the worker. The default is the host name.
            grace_seconds: How long runs can continue after `stop`. Later, they are returned to the server.
            stop: Set it to stop the worker. Without it, cancel the call.

        Raises:
            PermissionDeniedError: The server refused the token or a queue.
            ConfigurationError: The server supports another version of the worker API.
        """
        async with http_client(server, token) as http:
            worker = Worker(self, http, queues=queues, slots=slots, name=name)
            if stop is None:
                await worker.run(grace_seconds)
                return

            async def stop_worker() -> None:
                await stop.wait()
                worker.stop()

            stopping = asyncio.create_task(stop_worker())
            try:
                await worker.run(grace_seconds)
            finally:
                stopping.cancel()
                await asyncio.wait([stopping])

    def _configured(self) -> Server:
        if self._server is None:
            raise ConfigurationError("Call TaskApp.configure first")
        return self._server

    @property
    def _engine(self) -> Engine:
        return self._configured().engine

    # Runs

    async def start(
        self,
        task: Task[P, T],
        *args: Any,  # noqa: ANN401 - Python cannot combine the types of the inputs with the options
        key: str | None = None,
        session: Session | None = None,
        context: Mapping[str, Any] | None = None,
        resource: str | None = None,
        priority: int | None = None,
        at: datetime | None = None,
        start_within: timedelta | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> Run:
        """Start a task and return its run, without waiting for it.

        Args:
            task: The task.
            *args: Its inputs.
            key: Identifies the request. When a run of this task with the same key exists, it is returned.
            session: The application's SQLAlchemy session or connection. The run then exists only if the
                transaction of this session is committed.
            context: Data about the request, such as the user. Children inherit it.
            resource: What the run is about. It can be used as a filter.
            priority: Replaces the priority of the task. It does not change the priority of the queue.
            at: Earliest time of the start.
            start_within: The run fails when no worker starts it in this time.
            **kwargs: Its inputs.
        """
        if at is not None and at.tzinfo is None:
            raise InvalidInputError("The time of a start needs a time zone")
        self._check_declared(task)
        return await self._engine.start(
            task,
            task.bind(args, kwargs),
            session=session,
            key=key,
            context=context,
            resource=resource,
            priority=priority,
            available_at=at,
            start_within=start_within,
        )

    def _check_declared(self, task: Task[Any, Any]) -> None:
        if self.tasks.get(task.name) is not task:
            raise TaskDefinitionError(f"Task {task.name!r} belongs to another TaskApp. Call include first")

    async def get_run(self, run_id: str) -> Run:
        """Return a run."""
        return await self._engine.get_run(run_id)

    async def list_runs(
        self,
        *,
        task: Task[Any, Any] | str | None = None,
        state: RunState | None = None,
        resource: str | None = None,
        context: Mapping[str, str] | None = None,
        event_id: str | None = None,
        schedule_id: str | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        top_level: bool = False,
        limit: int = 100,
        before: str | None = None,
    ) -> list[Run]:
        """Return the runs that match every given filter, the newest first.

        Args:
            task: The task or its name.
            state: The current state.
            resource: The resource of the run.
            context: Expected values of context fields.
            event_id: The event that started the run.
            schedule_id: The schedule that started the run.
            created_after: Earliest time of creation.
            created_before: The run was created before this time.
            top_level: Leave out child runs.
            limit: Maximum number of runs.
            before: Identifier of the last run of the previous page.
        """
        return await self._engine.list_runs(
            task=task.name if isinstance(task, Task) else task,
            state=state,
            resource=resource,
            context=context,
            event_id=event_id,
            schedule_id=schedule_id,
            created_after=created_after,
            created_before=created_before,
            top_level=top_level,
            limit=limit,
            before=before,
        )

    async def get_tree(self, run_id: str) -> RunTree:
        """Return a run with all its descendants."""
        return await self._engine.get_tree(run_id)

    async def get_logs(self, run_id: str, *, after: int = 0, limit: int = 1000) -> list[LogRecord]:
        """Return the logs of a run. `after` is the identifier of the last line that is already known."""
        return await self._engine.get_logs(run_id, after=after, limit=limit)

    async def get_attempts(self, run_id: str) -> list[Attempt]:
        """Return each execution of a run."""
        return await self._engine.get_attempts(run_id)

    async def wait(self, run_id: str, seconds: float | None = None) -> Run:
        """Wait until a run is finished. Raise `TimeoutError` when `seconds` have passed."""
        return await self._configured().wait(run_id, seconds)

    def follow(self, run_id: str) -> AsyncGenerator[RunUpdate]:
        """Yield the current run at once, then each change, until the run is finished."""
        return self._configured().follow(run_id)

    async def check_lease(self, run_id: str, attempt: int, *, worker: str, session: Session | None = None) -> Run:
        """Return a run if this attempt of it still executes on this worker.

        A task on a remote worker can call the application's own API, for example to read a secret that must not
        be an input. The application calls this method there, so that a worker which lost the run changes nothing.

        Args:
            run_id: The run, from `ctx.run_id`.
            attempt: The attempt, from `ctx.attempt`.
            worker: Name of the worker identity that sent the request, from the application's own authentication.
            session: The application's SQLAlchemy session or connection. The run then keeps its state until the
                transaction of this session ends, so what the transaction writes belongs to this attempt.

        Raises:
            LeaseLostError: The run is finished, was given to another worker, or its lease ended.
        """
        return await self._engine.check_lease(worker, run_id, attempt, session)

    async def cancel(self, run_id: str) -> Run:
        """Cancel a run and its unfinished descendants.

        A run that executes stops at its next report, within a few seconds. Its state changes then.
        """
        return await self._engine.cancel(run_id)

    async def resolve(self, run_id: str, outcome: Resolution, result: JSONData = None) -> Run:
        """Decide what happens to a run that waits for an operator.

        Args:
            run_id: The run, in state `blocked`.
            outcome: `retry` executes it again, `failed` and `succeeded` finish it.
            result: The result, for the outcome `succeeded`.
        """
        return await self._engine.resolve(run_id, outcome, result)

    # Events and triggers

    async def publish(
        self,
        name: str,
        resource: str | None = None,
        payload: Mapping[str, Any] | None = None,
        *,
        context: Mapping[str, Any] | None = None,
        session: Session | None = None,
    ) -> Event:
        """Publish an event.

        Args:
            name: Name of the event, for example `device.drift_detected`.
            resource: What the event is about, for example the name of a device.
            payload: Data of the event.
            context: Data about the origin, such as the user. Runs that the event starts inherit it.
            session: The application's SQLAlchemy session or connection. The event then exists only if
                the transaction of this session is committed.
        """
        return await self._engine.publish(name, resource, payload or {}, context, session)

    async def get_event(self, event_id: str) -> EventDetail:
        """Return an event and what each matching trigger did."""
        return await self._engine.get_event(event_id)

    async def list_events(
        self, *, name: str | None = None, resource: str | None = None, limit: int = 100, before: str | None = None
    ) -> list[Event]:
        """Return events, the newest first."""
        return await self._engine.list_events(name=name, resource=resource, limit=limit, before=before)

    async def list_triggers(self) -> list[Trigger]:
        """Return the triggers declared in code and those created at runtime."""
        return await self._engine.list_triggers()

    async def create_trigger(
        self, name: str, pattern: EventPattern, *, start: Task[Any, Any], inputs: Mapping[str, Any] | None = None
    ) -> Trigger:
        """Create a trigger while the application runs. Its inputs are values or `from_event(...)`."""
        self._check_declared(start)
        return await self._engine.create_trigger(name, pattern, start, inputs or {})

    async def update_trigger(
        self,
        name: str,
        *,
        enabled: bool | None = None,
        pattern: EventPattern | None = None,
        inputs: Mapping[str, Any] | None = None,
    ) -> Trigger:
        """Enable, disable or change a trigger. One declared in code can only be enabled or disabled."""
        return await self._engine.update_trigger(name, enabled=enabled, pattern=pattern, inputs=inputs)

    async def delete_trigger(self, name: str) -> None:
        """Delete a trigger that was created at runtime."""
        await self._engine.delete_trigger(name)

    # Schedules

    async def schedule(
        self,
        task: Task[P, T],
        *args: Any,  # noqa: ANN401
        at: datetime | None = None,
        every: timedelta | None = None,
        cron: str | None = None,
        timezone: str = "UTC",
        on_missed: MissedRule = "skip",
        start_within: timedelta | None = None,
        key: str | None = None,
        context: Mapping[str, Any] | None = None,
        session: Session | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> Schedule:
        """Start a task once at a time, or repeatedly.

        Args:
            task: The task.
            *args: Its inputs.
            at: Time of a single start.
            every: Interval between two starts.
            cron: Cron expression, for example `0 * * * *`.
            timezone: Time zone of the cron expression, for example `Europe/Paris`.
            on_missed: What happens to a time that passed while the application was stopped: `skip` it,
                or `run_once`.
            start_within: The run fails when no worker starts it in this time.
            key: Identifies the schedule. Calling this method again with the same key updates it, so an
                application can declare its schedules each time it starts.
            context: Context of each run.
            session: The application's SQLAlchemy session or connection.
            **kwargs: Its inputs.
        """
        self._check_declared(task)
        return await self._engine.save_schedule(
            task,
            task.bind(args, kwargs),
            Recurrence(at=at, every=every, cron=cron, timezone=timezone),
            key=key,
            on_missed=on_missed,
            context=context,
            start_within=start_within,
            session=session,
        )

    async def list_schedules(self) -> list[Schedule]:
        """Return every schedule."""
        return await self._engine.list_schedules()

    async def update_schedule(
        self,
        schedule_id: str,
        *,
        enabled: bool | None = None,
        at: datetime | None = None,
        every: timedelta | None = None,
        cron: str | None = None,
        timezone: str = "UTC",
    ) -> Schedule:
        """Pause or resume a schedule with `enabled`, or give it other times."""
        recurrence = None
        if at is not None or every is not None or cron is not None:
            recurrence = Recurrence(at=at, every=every, cron=cron, timezone=timezone)
        return await self._engine.update_schedule(schedule_id, enabled=enabled, recurrence=recurrence)

    async def delete_schedule(self, schedule_id: str) -> None:
        """Delete a schedule. The runs that it started remain."""
        await self._engine.delete_schedule(schedule_id)

    # Operation

    async def list_workers(self) -> list[WorkerInfo]:
        """Return the workers that connected during the last seven days."""
        return await self._engine.list_workers()

    async def queue_statistics(self) -> list[QueueStatistics]:
        """Return the priority, the number of open runs and the age of the oldest waiting run of each queue.

        The queue with the highest priority is first. The list contains every declared queue, and each
        other queue that has open runs.
        """
        return await self._engine.queue_statistics()

    async def create_worker_token(
        self,
        name: str,
        *,
        queues: Sequence[str | Queue],
        tasks: Sequence[str] | None = None,
        start_tasks: Sequence[str] = (),
        events: Sequence[str] = (),
    ) -> str:
        """Create a token for a remote worker. The token cannot be read again later.

        Args:
            name: Name of the worker identity.
            queues: Queues from which it receives runs.
            tasks: Tasks that it may execute. None allows every task of its queues.
            start_tasks: Other tasks that it may start as children.
            events: Events that it may publish. A name can end with `*`.
        """
        return await self._tokens().create(
            name, queues=queue_names(queues), tasks=tasks, start_tasks=start_tasks, events=events
        )

    async def revoke_worker_token(self, name: str) -> None:
        """Revoke a worker token. The next request with it is refused."""
        await self._tokens().revoke(name)

    def _tokens(self) -> WorkerTokens:
        worker_auth = self._configured().worker_auth
        if not isinstance(worker_auth, WorkerTokens):
            raise ConfigurationError("Configure worker_auth=WorkerTokens() to use worker tokens")
        return worker_auth
