"""Every change of the state of runs, events, triggers and schedules.

Rules that keep concurrent changes correct:

- A transaction locks a parent before its children, and never the other way around.
- A search for work skips rows that another transaction has locked.
- Nothing outside the database is changed before the transaction is committed.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ValidationError
from sqlalchemy import ColumnElement, String, Table, and_, case, cast, delete, func, or_, select
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from sqlalchemy.orm import Session as SyncSession

from ._errors import (
    ConfigurationError,
    InvalidInputError,
    InvalidStateError,
    LeaseLostError,
    NotFoundError,
    PermissionDeniedError,
    RunCancelledError,
)
from ._json import encode_json
from ._models import (
    FINISHED_STATES,
    Attempt,
    Event,
    EventDetail,
    FailureReason,
    JSONData,
    LogRecord,
    MissedRule,
    Progress,
    QueueStatistics,
    Resolution,
    Run,
    RunState,
    RunTree,
    Schedule,
    Settings,
    Trigger,
    TriggerMatch,
    WorkerInfo,
    new_id,
)
from ._protocol import Assignment
from ._rules import (
    LIBRARY_EVENT_PREFIX,
    EventPattern,
    InputMapping,
    Recurrence,
    dump_mapping,
    load_mapping,
    map_inputs,
)
from ._signals import Signals
from ._tasks import Queue, Task
from .plugins import Delivery, Storage, WorkerIdentity

logger = logging.getLogger(__name__)

Session = AsyncSession | AsyncConnection
Outcome = Literal["succeeded", "failed", "cancelled", "returned"]

EVENTS_SIGNAL = "events"
SCHEDULES_SIGNAL = "schedules"

_OPEN_STATES = (RunState.PENDING, RunState.RUNNING, RunState.BLOCKED)
_KEEP_WORKERS = timedelta(days=7)
_WORKER_CONNECTED = timedelta(seconds=60)
_DELETE_BATCH = 500
_MAX_CLAIM_TRIES = 10


@dataclass(frozen=True, slots=True)
class CodeTrigger:
    """A trigger declared in code."""

    name: str
    pattern: EventPattern
    task: Task[Any, Any]
    inputs: InputMapping


class Registry(Protocol):
    """The declarations of the application."""

    tasks: dict[str, Task[Any, Any]]
    triggers: dict[str, CodeTrigger]
    queues: dict[str, Queue]


@dataclass(slots=True)
class Transaction:
    """An open transaction and what must happen after its commit."""

    connection: AsyncConnection
    now: datetime
    signals: set[str] = field(default_factory=set)
    ready: list[tuple[str, str]] = field(default_factory=list)


def run_signal(run_id: str) -> str:
    """Return the name of the notifications about one run."""
    return f"run:{run_id}"


def _limit_text(name: str, value: str | None, limit: int) -> str | None:
    if value is not None and len(value) > limit:
        raise InvalidInputError(f"{name} is longer than {limit} characters")
    if value is not None:
        encode_json(name, value)
    return value


def _concurrency_slot(task: Task[Any, Any], inputs: Mapping[str, Any]) -> tuple[str | None, int | None]:
    key, limit = task.concurrency_slot(inputs)
    return _limit_text("The value of the concurrency key", key, 700), limit


class Engine:
    """Applies the rules of Stafett to the database."""

    def __init__(
        self,
        registry: Registry,
        storage: Storage,
        delivery: Delivery,
        settings: Settings,
        clock: Callable[[], datetime],
        context_model: type[BaseModel] | None,
    ) -> None:
        self.registry = registry
        self.storage = storage
        self.delivery = delivery
        self.settings = settings
        self.clock = clock
        self.context_model = context_model
        self.signals = Signals()
        self.t = storage.tables
        self._after_commit_tasks: set[asyncio.Task[None]] = set()

    # Transactions

    @asynccontextmanager
    async def transaction(self, session: Session | None = None) -> AsyncGenerator[Transaction]:
        """Open a transaction, or take part in the transaction of the application."""
        if session is None:
            async with self.storage.begin() as connection:
                tx = Transaction(connection, self.clock())
                yield tx
            await self._after_commit(tx)
            return
        connection = session if isinstance(session, AsyncConnection) else await session.connection()
        tx = Transaction(connection, self.clock())
        yield tx
        if isinstance(session, AsyncSession):
            announced = False

            def committed(sync_session: SyncSession) -> None:
                # SQLAlchemy also calls this function when a savepoint ends, which commits nothing yet.
                nonlocal announced
                if announced or sync_session.in_nested_transaction():
                    return
                announced = True
                task = asyncio.get_running_loop().create_task(self._after_commit(tx))
                self._after_commit_tasks.add(task)
                task.add_done_callback(self._after_commit_tasks.discard)

            sqlalchemy_event.listen(session.sync_session, "after_commit", committed)

    async def _after_commit(self, tx: Transaction) -> None:
        for name in tx.signals:
            self.signals.notify(name)
        for queue, run_id in tx.ready:
            await self.delivery.ready(queue, run_id)

    # Validation

    def task(self, name: str) -> Task[Any, Any]:
        """Return a declared task."""
        try:
            return self.registry.tasks[name]
        except KeyError:
            raise NotFoundError(f"No task named {name!r} is declared") from None

    def check_context(self, context: Mapping[str, Any] | None) -> dict[str, Any]:
        """Validate a context with the model of the application and return it as JSON data."""
        value: Mapping[str, Any] = context or {}
        if self.context_model is not None and value:
            try:
                value = self.context_model.model_validate(dict(value)).model_dump(mode="json", exclude_unset=True)
            except ValidationError as exc:
                raise InvalidInputError(f"The context is invalid: {exc}") from exc
        return self.check_json("The context", dict(value))

    def check_json(self, name: str, value: JSONData) -> JSONData:
        """Refuse data that JSON cannot represent or that is too large."""
        encode_json(name, value, self.settings.max_payload_bytes)
        return value

    # Starting runs

    async def insert_run(
        self,
        tx: Transaction,
        task: Task[Any, Any],
        inputs: dict[str, Any],
        *,
        context: Mapping[str, Any] | None = None,
        resource: str | None = None,
        priority: int | None = None,
        available_at: datetime | None = None,
        key: str | None = None,
        parent: RowMapping | None = None,
        child_key: str | None = None,
        event_id: str | None = None,
        schedule_id: str | None = None,
        chain_length: int = 0,
        run_id: str | None = None,
        start_within: timedelta | None = None,
    ) -> Run | None:
        """Insert a run. Return None when a run with the same key exists."""
        self.check_json(f"The inputs of task {task.name!r}", inputs)
        options = task.options
        concurrency_key, concurrency_limit = _concurrency_slot(task, inputs)
        run_id = run_id or new_id()
        available_at = available_at or tx.now
        values = {
            "id": run_id,
            "task": task.name,
            "queue": options.queue,
            "state": RunState.PENDING,
            "inputs": inputs,
            "context": dict(context or {}),
            "resource": _limit_text("The resource", resource, 500),
            "priority": options.priority if priority is None else priority,
            "available_at": available_at,
            "start_before": available_at + start_within if start_within else None,
            "key": _limit_text("The key", key, 500),
            "parent_id": parent["id"] if parent else None,
            "root_id": parent["root_id"] if parent else run_id,
            "child_key": _limit_text("The key", child_key, 500),
            "parent_attempt": parent["attempt"] if parent else None,
            "concurrency_key": concurrency_key,
            "concurrency_limit": concurrency_limit,
            "attempt": 0,
            "confirmed": False,
            "failures": 0,
            "losses": 0,
            "retries": options.retries,
            "retry_delay": options.retry_delay,
            "timeout": options.timeout,
            "on_worker_lost": options.on_worker_lost,
            "cancel_requested": False,
            "event_id": event_id,
            "schedule_id": schedule_id,
            "chain_length": chain_length,
            "version": 1,
            "created_at": tx.now,
        }
        if not await self.storage.insert_or_ignore(tx.connection, self.t.runs, values):
            return None
        if available_at <= tx.now:
            tx.ready.append((options.queue, run_id))
        if parent is not None:
            tx.signals.add(run_signal(parent["id"]))
        return Run.model_validate({**values, "progress": {}})

    async def start(
        self,
        task: Task[Any, Any],
        inputs: dict[str, Any],
        *,
        session: Session | None = None,
        key: str | None = None,
        context: Mapping[str, Any] | None = None,
        resource: str | None = None,
        priority: int | None = None,
        available_at: datetime | None = None,
        start_within: timedelta | None = None,
    ) -> Run:
        """Start a run, or return the existing run with the same task and key."""
        context = self.check_context(context)
        async with self.transaction(session) as tx:
            run = await self.insert_run(
                tx,
                task,
                inputs,
                context=context,
                resource=resource,
                priority=priority,
                available_at=available_at,
                start_within=start_within,
                key=key,
            )
            if run is None:
                runs = self.t.runs
                statement = select(runs).where(runs.c.task == task.name, runs.c.key == key)
                run = _run((await tx.connection.execute(statement)).mappings().one())
            return run

    # Work for workers

    async def register_worker(
        self,
        identity: WorkerIdentity,
        worker_id: str,
        *,
        name: str,
        queues: Sequence[str],
        tasks: Sequence[str],
        version: str,
        slots: int,
    ) -> None:
        """Record that a worker is connected."""
        workers = self.t.workers
        async with self.transaction() as tx:
            values = {
                "name": name,
                "queues": list(queues),
                "tasks": list(tasks),
                "version": version,
                "slots": slots,
                "last_seen_at": tx.now,
                "stopped_at": None,
            }
            new = {"id": worker_id, "identity": identity.name, **values}
            if await self.storage.insert_or_ignore(tx.connection, workers, new):
                return
            result = await tx.connection.execute(
                workers.update().where(workers.c.id == worker_id, workers.c.identity == identity.name).values(**values)
            )
            if result.rowcount == 0:
                raise PermissionDeniedError("Another identity uses this worker identifier")

    async def stop_worker(self, identity: WorkerIdentity, worker_id: str) -> None:
        """Record that a worker stopped."""
        workers = self.t.workers
        async with self.transaction() as tx:
            await tx.connection.execute(
                workers.update()
                .where(workers.c.id == worker_id, workers.c.identity == identity.name)
                .values(stopped_at=tx.now)
            )

    async def is_worker_stopped(self, worker_id: str) -> bool:
        """Return whether a worker announced its stop, possibly to another server process."""
        workers = self.t.workers
        async with self.storage.read() as connection:
            statement = select(workers.c.stopped_at).where(workers.c.id == worker_id)
            return (await connection.execute(statement)).scalar_one_or_none() is not None

    def _claimable(self, queues: Sequence[str], tasks: Sequence[str], now: datetime) -> list[ColumnElement[bool]]:
        runs = self.t.runs
        active = runs.alias("active")
        active_count = (
            select(func.count())
            .where(
                active.c.concurrency_key == runs.c.concurrency_key,
                active.c.state.in_((RunState.RUNNING, RunState.BLOCKED)),
            )
            .scalar_subquery()
        )
        return [
            runs.c.state == RunState.PENDING,
            runs.c.queue.in_(queues),
            runs.c.task.in_(tasks),
            runs.c.available_at <= now,
            or_(runs.c.start_before.is_(None), runs.c.start_before > now),
            or_(runs.c.concurrency_key.is_(None), active_count < runs.c.concurrency_limit),
        ]

    async def claim(
        self, identity: WorkerIdentity, worker_id: str, queues: Sequence[str], tasks: Sequence[str]
    ) -> Assignment | None:
        """Give the next run to a worker."""
        runs = self.t.runs
        tasks = [task for task in tasks if identity.may_execute(task)]
        if not tasks:
            return None
        async with self.storage.read() as connection:
            # Most calls find nothing. They must not take the write lock of SQLite.
            statement = select(runs.c.id).where(*self._claimable(queues, tasks, self.clock())).limit(1)
            if (await connection.execute(statement)).first() is None:
                return None
        async with self.transaction() as tx:
            row = await self._select_claim(tx, queues, tasks)
            if row is None:
                return None
            attempt = row["attempt"] + 1
            changes = {
                "state": RunState.RUNNING,
                "attempt": attempt,
                "confirmed": False,
                "worker_id": worker_id,
                "worker_identity": identity.name,
                "lease_expires_at": tx.now + timedelta(seconds=self.settings.confirm_seconds),
            }
            await self._update_run(tx, row, changes)
            await tx.connection.execute(
                self.t.attempts.insert().values(
                    run_id=row["id"], number=attempt, worker_id=worker_id, claimed_at=tx.now
                )
            )
            event = None
            if row["event_id"] is not None:
                event = await self._event_row(tx.connection, row["event_id"])
            return Assignment(
                run=_run({**row, **changes}),
                timeout=row["timeout"],
                lease_seconds=self.settings.lease_seconds,
                report_interval_seconds=self.settings.report_interval_seconds,
                max_payload_bytes=self.settings.max_payload_bytes,
                event=Event.model_validate(dict(event)) if event else None,
            )

    def _queue_priority(self, name: str) -> int:
        queue = self.registry.queues.get(name)
        return 0 if queue is None else queue.priority

    def _claim_order(self, queues: Sequence[str]) -> list[ColumnElement[Any]]:
        runs = self.t.runs
        # Child runs come first, so that work that has started finishes before new work starts.
        order = [runs.c.priority.desc(), case((runs.c.parent_id.is_(None), 1), else_=0), runs.c.id]
        priorities = {name: self._queue_priority(name) for name in queues}
        if len(set(priorities.values())) > 1:
            # The runs do not contain the priority of their queue, so a new priority also applies to runs that wait.
            order.insert(0, case(priorities, value=runs.c.queue).desc())
        return order

    async def _select_claim(self, tx: Transaction, queues: Sequence[str], tasks: Sequence[str]) -> RowMapping | None:
        runs = self.t.runs
        order = self._claim_order(queues)
        busy_keys: list[str] = []
        for _ in range(_MAX_CLAIM_TRIES):
            conditions = self._claimable(queues, tasks, tx.now)
            if busy_keys:
                conditions.append(or_(runs.c.concurrency_key.is_(None), runs.c.concurrency_key.not_in(busy_keys)))
            statement = (
                select(runs).where(*conditions).order_by(*order).limit(1).with_for_update(skip_locked=True, of=runs)
            )
            row = (await tx.connection.execute(statement)).mappings().first()
            if row is None or row["concurrency_key"] is None:
                return row
            # Two servers can count the active runs at the same time. The lock lets one of them
            # continue, and the second count reads what the other one committed.
            if await self.storage.try_lock(tx.connection, f"concurrency:{row['concurrency_key']}"):
                count = select(func.count()).where(
                    runs.c.concurrency_key == row["concurrency_key"],
                    runs.c.state.in_((RunState.RUNNING, RunState.BLOCKED)),
                )
                if ((await tx.connection.execute(count)).scalar() or 0) < row["concurrency_limit"]:
                    return row
            busy_keys.append(row["concurrency_key"])
        return None

    async def _leased(
        self, tx: Transaction, identity: WorkerIdentity, run_id: str, attempt: int, *, lock: bool = True
    ) -> RowMapping:
        """Return the run if this attempt still has the right to change it."""
        row = await self._run_row(tx.connection, run_id, lock=lock)
        if (
            row is None
            or row["state"] != RunState.RUNNING
            or row["attempt"] != attempt
            or row["worker_identity"] != identity.name
            or row["lease_expires_at"] <= tx.now
        ):
            raise LeaseLostError(f"Attempt {attempt} no longer has the lease of run {run_id}")
        return row

    async def report(
        self,
        identity: WorkerIdentity,
        run_id: str,
        attempt: int,
        progress: Progress | None = None,
        logs: Sequence[Mapping[str, Any]] = (),
        checkpoint: Mapping[str, Any] | None = None,
    ) -> bool:
        """Confirm the attempt, renew its lease and save what it reports. Return whether to cancel."""
        async with self.transaction() as tx:
            row = await self._leased(tx, identity, run_id, attempt)
            changes: dict[str, Any] = {
                "lease_expires_at": tx.now + timedelta(seconds=self.settings.lease_seconds),
            }
            if not row["confirmed"]:
                changes["confirmed"] = True
                changes["start_before"] = None
                changes["started_at"] = row["started_at"] or tx.now
                attempts = self.t.attempts
                await tx.connection.execute(
                    attempts.update()
                    .where(attempts.c.run_id == run_id, attempts.c.number == attempt)
                    .values(started_at=tx.now)
                )
                await self._publish_run_event(tx, row, "started", {"attempt": attempt})
            changes.update(self._progress(progress))
            if checkpoint is not None:
                changes["checkpoint"] = self.check_json("The checkpoint", dict(checkpoint))
            await self._insert_logs(tx, run_id, attempt, logs)
            visible = bool(logs) or len(changes) > 1
            await self._update_run(tx, row, changes, visible=visible)
            workers = self.t.workers
            await tx.connection.execute(
                workers.update()
                .where(workers.c.id == row["worker_id"], workers.c.last_seen_at < tx.now - timedelta(seconds=10))
                .values(last_seen_at=tx.now)
            )
            return row["cancel_requested"]

    def _progress(self, progress: Progress | None) -> dict[str, Any]:
        if progress is None:
            return {}
        return {"progress": self.check_json("The progress", progress.model_dump(mode="json"))}

    async def _insert_logs(self, tx: Transaction, run_id: str, attempt: int, logs: Sequence[Mapping[str, Any]]) -> None:
        if logs:
            rows = [{"run_id": run_id, "attempt": attempt, **log} for log in logs]
            await tx.connection.execute(self.t.logs.insert(), rows)

    async def complete(
        self,
        identity: WorkerIdentity,
        run_id: str,
        attempt: int,
        outcome: Outcome,
        *,
        result: JSONData = None,
        error: dict[str, Any] | None = None,
        progress: Progress | None = None,
        logs: Sequence[Mapping[str, Any]] = (),
    ) -> None:
        """Save how an attempt ended."""
        self.check_json("The result", result)
        async with self.transaction() as tx:
            try:
                row = await self._leased(tx, identity, run_id, attempt)
            except LeaseLostError:
                if await self._already_completed(tx, identity, run_id, attempt, outcome):
                    return  # The worker did not receive the first answer and sent the outcome again.
                raise
            await self._insert_logs(tx, run_id, attempt, logs)
            row = {**row, **self._progress(progress)}
            if outcome == "succeeded":
                await self._finish(tx, row, RunState.SUCCEEDED, outcome, result=result)
            elif outcome == "returned":
                await self._apply_worker_lost_rule(tx, row, outcome)
            elif row["cancel_requested"]:
                await self._finish(tx, row, RunState.CANCELLED, "cancelled", error=error)
            elif row["failures"] < row["retries"]:
                available_at = tx.now + timedelta(seconds=row["retry_delay"])
                await self._requeue(
                    tx, row, "failed", error, {"failures": row["failures"] + 1, "available_at": available_at}
                )
            else:
                await self._finish(tx, row, RunState.FAILED, "failed", error=error, reason="error")

    async def _already_completed(
        self, tx: Transaction, identity: WorkerIdentity, run_id: str, attempt: int, outcome: Outcome
    ) -> bool:
        attempts, runs = self.t.attempts, self.t.runs
        statement = (
            select(attempts.c.outcome)
            .join(runs, runs.c.id == attempts.c.run_id)
            .where(
                attempts.c.run_id == run_id,
                attempts.c.number == attempt,
                or_(runs.c.attempt > attempt, runs.c.worker_identity == identity.name),
            )
        )
        recorded = (await tx.connection.execute(statement)).scalar()
        return recorded == outcome or (recorded == "cancelled" and outcome == "failed")

    async def check_lease(self, worker_name: str, run_id: str, attempt: int, session: Session | None = None) -> Run:
        """Return the run if this attempt still executes. Otherwise raise `LeaseLostError`."""
        identity = WorkerIdentity(name=worker_name)
        if session is None:
            async with self.storage.read() as connection:
                tx = Transaction(connection, self.clock())
                return _run(await self._leased(tx, identity, run_id, attempt, lock=False))
        async with self.transaction(session) as tx:
            return _run(await self._leased(tx, identity, run_id, attempt))

    async def start_child(
        self,
        identity: WorkerIdentity,
        run_id: str,
        attempt: int,
        key: str,
        task_name: str,
        inputs: Mapping[str, Any],
        start_within: timedelta | None = None,
        session: Session | None = None,
    ) -> Run:
        """Start a child run, or return the child that already has this key."""
        task = self.registry.tasks.get(task_name)
        if task is None or not identity.may_start(task_name, task.options.queue):
            raise PermissionDeniedError(f"Worker {identity.name!r} may not start task {task_name!r}")
        values = task.bind_json(inputs)
        async with self.transaction(session) as tx:
            parent = await self._leased(tx, identity, run_id, attempt)
            if parent["cancel_requested"]:
                raise RunCancelledError(f"Run {run_id} is being cancelled")
            await self._check_ancestors(tx, parent, task, values)
            child = await self.insert_run(
                tx,
                task,
                values,
                context=parent["context"],
                resource=parent["resource"],
                priority=max(parent["priority"], task.options.priority),
                parent=parent,
                child_key=key,
                chain_length=parent["chain_length"],
                start_within=start_within,
            )
            if child is not None:
                return child
            runs = self.t.runs
            statement = select(runs).where(runs.c.parent_id == run_id, runs.c.child_key == key).with_for_update()
            row = (await tx.connection.execute(statement)).mappings().one()
            if row["task"] != task_name:
                raise InvalidInputError(f"The key {key!r} already identifies a run of task {row['task']!r}")
            await tx.connection.execute(runs.update().where(runs.c.id == row["id"]).values(parent_attempt=attempt))
            # A child executes again only when its own code raised an error, and only for a new attempt
            # of the parent. After the loss of a worker its effects are unknown, and the decision of a
            # user to cancel it or of an operator to fail it stays valid.
            if row["failure_reason"] != "error" or row["parent_attempt"] == attempt:
                return _run(row)
            self.check_json(f"The inputs of task {task.name!r}", values)
            concurrency_key, concurrency_limit = task.concurrency_slot(values)
            changes = {
                "state": RunState.PENDING,
                "inputs": values,
                "concurrency_key": concurrency_key,
                "concurrency_limit": concurrency_limit,
                "available_at": tx.now,
                "start_before": tx.now + start_within if start_within else None,
                "checkpoint": None,
                "failures": 0,
                "losses": 0,
                "cancel_requested": False,
                "error": None,
                "failure_reason": None,
                "finished_at": None,
            }
            await self._update_run(tx, row, changes)
            tx.ready.append((row["queue"], row["id"]))
            return _run({**row, **changes})

    async def _check_ancestors(
        self, tx: Transaction, parent: RowMapping, task: Task[Any, Any], inputs: Mapping[str, Any]
    ) -> None:
        """Refuse a child that would wait for a concurrency limit that its own ancestor uses."""
        concurrency_key, _ = task.concurrency_slot(inputs)
        row: RowMapping | None = parent if concurrency_key is not None else None
        while row is not None:
            if row["concurrency_key"] == concurrency_key:
                raise InvalidInputError(
                    f"Task {task.name!r} cannot start here, because it would wait for the concurrency limit "
                    f"{concurrency_key!r} that run {row['id']} uses"
                )
            row = await self._run_row(tx.connection, row["parent_id"]) if row["parent_id"] else None

    async def get_child(self, identity: WorkerIdentity, run_id: str, attempt: int, child_id: str) -> Run:
        """Return a child of a run that this worker executes."""
        async with self.storage.read() as connection:
            parent = await self._leased(Transaction(connection, self.clock()), identity, run_id, attempt, lock=False)
            if parent["cancel_requested"]:
                raise RunCancelledError(f"Run {run_id} is being cancelled")
            child = await self._run_row(connection, child_id)
        if child is None or child["parent_id"] != run_id:
            raise NotFoundError(f"Run {run_id} has no child {child_id}")
        return _run(child)

    async def publish_from_run(
        self,
        identity: WorkerIdentity,
        run_id: str,
        attempt: int,
        *,
        key: str,
        name: str,
        resource: str | None,
        payload: Mapping[str, Any],
        context: Mapping[str, Any],
    ) -> str:
        """Publish an event from a task once, even when the task runs again."""
        if not identity.may_publish(name):
            raise PermissionDeniedError(f"Worker {identity.name!r} may not publish event {name!r}")
        async with self.transaction() as tx:
            row = await self._leased(tx, identity, run_id, attempt)
            # A worker can add fields to the context of its run, but not replace them.
            merged = {**context, **row["context"]}
            if context:
                merged = self.check_context(merged)
            event = await self._insert_event(tx, name, resource, payload, merged, run=row, key=key)
            if event is not None:
                return event.id
            events = self.t.events
            statement = select(events.c.id).where(events.c.run_id == run_id, events.c.key == key)
            return (await tx.connection.execute(statement)).scalar_one()

    # State changes

    async def _update_run(
        self, tx: Transaction, row: Mapping[str, Any], changes: Mapping[str, Any], *, visible: bool = True
    ) -> None:
        runs = self.t.runs
        values = dict(changes)
        if visible:
            values["version"] = runs.c.version + 1
            tx.signals.add(run_signal(row["id"]))
            if row["parent_id"] is not None:
                tx.signals.add(run_signal(row["parent_id"]))
        await tx.connection.execute(runs.update().where(runs.c.id == row["id"]).values(**values))

    async def _end_attempt(
        self, tx: Transaction, row: Mapping[str, Any], outcome: str, error: dict[str, Any] | None
    ) -> None:
        attempts = self.t.attempts
        await tx.connection.execute(
            attempts.update()
            .where(attempts.c.run_id == row["id"], attempts.c.number == row["attempt"], attempts.c.ended_at.is_(None))
            .values(ended_at=tx.now, outcome=outcome, error=error)
        )

    async def _finish(
        self,
        tx: Transaction,
        row: Mapping[str, Any],
        state: RunState,
        outcome: str,
        *,
        result: JSONData = None,
        error: dict[str, Any] | None = None,
        reason: FailureReason | None = None,
    ) -> None:
        await self._end_attempt(tx, row, outcome, error)
        changes = {
            "state": state,
            "result": result,
            "error": error,
            "failure_reason": reason,
            "progress": row["progress"],
            "lease_expires_at": None,
            "finished_at": tx.now,
        }
        await self._update_run(tx, row, changes)
        await self._publish_run_event(tx, row, state.value, {"error": error} if error else {})
        await self._announce_next(tx, row)

    async def _announce_next(self, tx: Transaction, row: Mapping[str, Any]) -> None:
        """Announce a run that waited for the concurrency limit that this run used."""
        if row["concurrency_key"] is None or row["state"] == RunState.PENDING:
            return
        runs = self.t.runs
        statement = (
            select(runs.c.queue, runs.c.id)
            .where(
                runs.c.concurrency_key == row["concurrency_key"],
                runs.c.state == RunState.PENDING,
                runs.c.available_at <= tx.now,
            )
            .limit(1)
        )
        following = (await tx.connection.execute(statement)).first()
        if following is not None:
            tx.ready.append((following.queue, following.id))

    async def _requeue(
        self,
        tx: Transaction,
        row: Mapping[str, Any],
        outcome: str,
        error: dict[str, Any] | None,
        changes: Mapping[str, Any],
    ) -> None:
        await self._end_attempt(tx, row, outcome, error)
        values = {
            "state": RunState.PENDING,
            "lease_expires_at": None,
            "available_at": tx.now,
            "error": error,
            "progress": row["progress"],
            **changes,
        }
        await self._update_run(tx, row, values)
        if values["available_at"] <= tx.now:
            tx.ready.append((row["queue"], row["id"]))
        await self._announce_next(tx, row)

    async def _apply_worker_lost_rule(self, tx: Transaction, row: Mapping[str, Any], outcome: str) -> None:
        """Decide what happens to a run whose worker disappeared or returned it."""
        error = {
            "type": "WorkerLost" if outcome == "lost" else "WorkerStopped",
            "message": f"Worker {row['worker_id']} "
            + ("stopped reporting" if outcome == "lost" else "stopped before the run finished"),
        }
        losses = row["losses"] + (outcome == "lost")
        if row["cancel_requested"]:
            await self._finish(tx, row, RunState.CANCELLED, outcome, error=error)
        elif not row["confirmed"]:
            # The worker never executed the code, so a repetition is always safe.
            await self._requeue(tx, row, "unconfirmed", None, {})
        elif row["on_worker_lost"] == "retry" and losses <= self.settings.max_worker_losses:
            await self._requeue(tx, row, outcome, error, {"losses": losses})
        elif row["on_worker_lost"] == "wait_for_operator":
            await self._end_attempt(tx, row, outcome, error)
            changes = {"state": RunState.BLOCKED, "lease_expires_at": None, "error": error}
            await self._update_run(tx, row, changes)
            await self._publish_run_event(tx, row, "blocked", {"error": error})
        else:
            if row["on_worker_lost"] == "retry":
                error["message"] += f". This happened {losses} times"
            await self._finish(tx, row, RunState.FAILED, outcome, error=error, reason="worker_lost")

    async def cancel(self, run_id: str) -> Run:
        """Cancel a run and its unfinished descendants."""
        runs = self.t.runs
        async with self.transaction() as tx:
            row = await self._run_row(tx.connection, run_id, lock=True)
            if row is None:
                raise NotFoundError(f"No run {run_id}")
            level = [row]
            while level:
                for run in level:
                    await self._cancel_one(tx, run)
                # A child that starts now belongs to a row that this transaction has locked, so the
                # next statement finds each child that was saved before the lock.
                statement = (
                    select(runs)
                    .where(runs.c.parent_id.in_([run["id"] for run in level]))
                    .order_by(runs.c.id)
                    .with_for_update()
                )
                level = list((await tx.connection.execute(statement)).mappings())
            row = await self._run_row(tx.connection, run_id)
            assert row is not None
            return _run(row)

    async def _cancel_one(self, tx: Transaction, row: RowMapping) -> None:
        if row["state"] in FINISHED_STATES or row["cancel_requested"]:
            return
        if row["state"] == RunState.RUNNING and row["confirmed"]:
            await self._update_run(tx, row, {"cancel_requested": True})
        else:
            await self._finish(tx, {**row, "progress": row["progress"]}, RunState.CANCELLED, "cancelled")

    async def resolve(self, run_id: str, resolution: Resolution, result: JSONData = None) -> Run:
        """Record the decision of an operator about a blocked run."""
        async with self.transaction() as tx:
            row = await self._run_row(tx.connection, run_id, lock=True)
            if row is None:
                raise NotFoundError(f"No run {run_id}")
            if row["state"] != RunState.BLOCKED:
                raise InvalidStateError(f"Run {run_id} does not wait for an operator. Its state is {row['state']}")
            if resolution == "retry":
                await self._requeue(tx, row, "lost", None, {"losses": 0})
            elif resolution == "succeeded":
                task = self.task(row["task"])
                result = self.check_json("The result", task.dump_result(task.parse_result(result)))
                await self._finish(tx, row, RunState.SUCCEEDED, "lost", result=result)
            else:
                await self._finish(tx, row, RunState.FAILED, "lost", error=row["error"], reason="operator")
            row = await self._run_row(tx.connection, run_id)
            assert row is not None
            return _run(row)

    async def recover_lost_runs(self) -> int:
        """Apply the recovery rule to each run whose lease expired. Return the number of runs."""
        runs = self.t.runs

        def lost(now: datetime) -> ColumnElement[bool]:
            return and_(runs.c.state == RunState.RUNNING, runs.c.lease_expires_at <= now)

        async def recover(tx: Transaction, row: RowMapping) -> None:
            logger.warning("Worker %s lost run %s of task %s", row["worker_id"], row["id"], row["task"])
            await self._apply_worker_lost_rule(tx, row, "lost")

        return await self._for_each_run(lost, recover)

    async def fail_late_runs(self) -> int:
        """Fail each run that no worker started in the time that its schedule allows."""
        runs = self.t.runs

        def late(now: datetime) -> ColumnElement[bool]:
            return and_(runs.c.state == RunState.PENDING, runs.c.start_before <= now)

        async def fail(tx: Transaction, row: RowMapping) -> None:
            error = {"type": "NotStarted", "message": f"No worker started the run before {row['start_before']}"}
            await self._finish(tx, row, RunState.FAILED, "failed", error=error, reason="not_started")

        return await self._for_each_run(late, fail)

    async def _for_each_run(
        self,
        condition: Callable[[datetime], ColumnElement[bool]],
        change: Callable[[Transaction, RowMapping], Awaitable[None]],
    ) -> int:
        """Change each matching run in its own transaction, so that one error does not stop the others."""
        runs = self.t.runs
        failed: list[str] = []
        count = 0
        while True:
            async with self.storage.read() as connection:
                statement = select(runs.c.id).where(condition(self.clock()), runs.c.id.not_in(failed)).limit(1)
                if (await connection.execute(statement)).first() is None:
                    return count
            run_id: str | None = None
            try:
                async with self.transaction() as tx:
                    statement = (
                        select(runs)
                        .where(condition(tx.now), runs.c.id.not_in(failed))
                        .limit(1)
                        .with_for_update(skip_locked=True)
                    )
                    row = (await tx.connection.execute(statement)).mappings().first()
                    if row is None:
                        return count
                    run_id = row["id"]
                    await change(tx, row)
                    count += 1
            except Exception:
                if run_id is None:
                    raise
                logger.exception("The state of run %s could not be changed", run_id)
                failed.append(run_id)

    # Events

    async def publish(
        self,
        name: str,
        resource: str | None,
        payload: Mapping[str, Any],
        context: Mapping[str, Any] | None,
        session: Session | None = None,
    ) -> Event:
        """Publish an event from application code."""
        async with self.transaction(session) as tx:
            event = await self._insert_event(tx, name, resource, payload, self.check_context(context))
            assert event is not None  # without a key there is no duplicate
            return event

    async def _insert_event(
        self,
        tx: Transaction,
        name: str,
        resource: str | None,
        payload: Mapping[str, Any],
        context: Mapping[str, Any],
        *,
        run: Mapping[str, Any] | None = None,
        key: str | None = None,
        library: bool = False,
    ) -> Event | None:
        if not library and (not name or name.startswith(LIBRARY_EVENT_PREFIX)):
            raise InvalidInputError(f"An event name cannot be empty or start with {LIBRARY_EVENT_PREFIX!r}")
        values = {
            "id": new_id(),
            "name": _limit_text("The event name", name, 200),
            "resource": _limit_text("The resource", resource, 500),
            "payload": self.check_json("The payload", dict(payload)),
            "context": self.check_json("The context", dict(context)),
            "run_id": run["id"] if run else None,
            "key": _limit_text("The key", key, 500),
            "chain_length": run["chain_length"] if run else 0,
            "created_at": tx.now,
        }
        if not await self.storage.insert_or_ignore(tx.connection, self.t.events, values):
            return None
        tx.signals.add(EVENTS_SIGNAL)
        return Event.model_validate(values)

    async def _publish_run_event(
        self, tx: Transaction, row: Mapping[str, Any], change: str, details: Mapping[str, Any]
    ) -> None:
        payload = {"run_id": row["id"], "task": row["task"], "resource": row["resource"], **details}
        name = f"{LIBRARY_EVENT_PREFIX}run.{change}"
        await self._insert_event(tx, name, row["id"], payload, row["context"], run=row, library=True)

    async def process_events(self) -> int:
        """Start the tasks of the triggers that match new events. Return the number of events."""
        events = self.t.events
        count = 0
        failed: list[str] = []
        while True:
            condition = and_(events.c.processed_at.is_(None), events.c.id.not_in(failed))
            async with self.storage.read() as connection:
                if (await connection.execute(select(events.c.id).where(condition).limit(1))).first() is None:
                    return count
            event_id: str | None = None
            try:
                async with self.transaction() as tx:
                    statement = (
                        select(events).where(condition).order_by(events.c.id).limit(1).with_for_update(skip_locked=True)
                    )
                    row = (await tx.connection.execute(statement)).mappings().first()
                    if row is None:
                        return count
                    event_id = row["id"]
                    await self.process_event(tx, Event.model_validate(dict(row)))
                    count += 1
            except Exception:
                if event_id is None:
                    raise
                # The other events must not wait for this one. The next call tries it again.
                logger.exception("Event %s could not be processed", event_id)
                failed.append(event_id)

    async def process_event(self, tx: Transaction, event: Event) -> None:
        """Start one run for each trigger that matches an event and has not started one yet."""
        triggers = self.t.triggers
        statement = select(triggers).where(triggers.c.enabled.is_(True)).order_by(triggers.c.name)
        for row in (await tx.connection.execute(statement)).mappings().all():
            if not EventPattern(row["event"], row["conditions"]).matches(event):
                continue
            await self._apply_trigger(tx, event, row)
        events = self.t.events
        await tx.connection.execute(events.update().where(events.c.id == event.id).values(processed_at=tx.now))

    async def _apply_trigger(self, tx: Transaction, event: Event, row: RowMapping) -> None:
        match: dict[str, Any] = {"event_id": event.id, "trigger_name": row["name"], "run_id": None}
        code_trigger = self.registry.triggers.get(row["name"]) if row["source"] == "code" else None
        inputs: dict[str, Any] = {}
        if event.chain_length >= self.settings.max_chain_length:
            match["outcome"] = "chain_too_long"
            match["error"] = f"The chain of events and tasks is longer than {self.settings.max_chain_length}"
        else:
            try:
                if row["source"] == "code" and code_trigger is None:
                    raise NotFoundError(f"Trigger {row['name']!r} is not declared in this server process")
                mapping = code_trigger.inputs if code_trigger else load_mapping(row["inputs"] or {})
                inputs = self.task(row["task"]).bind((), map_inputs(event, mapping))
                self.check_json("The inputs", inputs)
                _concurrency_slot(self.task(row["task"]), inputs)
                match.update(outcome="started", run_id=new_id())
            except Exception as exc:  # the mapping is application code
                match["outcome"] = "invalid"
                match["error"] = f"{type(exc).__name__}: {exc}"
        if match["outcome"] != "started":
            logger.warning("Trigger %s did not start for event %s: %s", row["name"], event.id, match["error"])
        if not await self.storage.insert_or_ignore(tx.connection, self.t.trigger_matches, match):
            return  # This event already started this trigger.
        if match["outcome"] == "started":
            await self.insert_run(
                tx,
                self.task(row["task"]),
                inputs,
                context=event.context,
                resource=event.resource,
                event_id=event.id,
                chain_length=event.chain_length + 1,
                run_id=match["run_id"],
            )

    async def _event_row(self, connection: AsyncConnection, event_id: str) -> RowMapping | None:
        events = self.t.events
        return (await connection.execute(select(events).where(events.c.id == event_id))).mappings().first()

    async def get_event(self, event_id: str) -> EventDetail:
        """Return an event with its trigger matches."""
        matches = self.t.trigger_matches
        async with self.storage.read() as connection:
            row = await self._event_row(connection, event_id)
            if row is None:
                raise NotFoundError(f"No event {event_id}")
            statement = select(matches).where(matches.c.event_id == event_id).order_by(matches.c.trigger_name)
            found = (await connection.execute(statement)).mappings().all()
        return EventDetail(
            event=Event.model_validate(dict(row)),
            matches=[TriggerMatch.model_validate(dict(match)) for match in found],
        )

    async def list_events(
        self, *, name: str | None = None, resource: str | None = None, limit: int = 100, before: str | None = None
    ) -> list[Event]:
        """Return events, the newest first."""
        events = self.t.events
        statement = select(events).order_by(events.c.id.desc()).limit(limit)
        if name is not None:
            statement = statement.where(events.c.name == name)
        if resource is not None:
            statement = statement.where(events.c.resource == resource)
        if before is not None:
            statement = statement.where(events.c.id < before)
        async with self.storage.read() as connection:
            rows = (await connection.execute(statement)).mappings().all()
        return [Event.model_validate(dict(row)) for row in rows]

    # Triggers

    async def save_code_triggers(self) -> None:
        """Save the triggers declared in code, and keep whether they are enabled."""
        triggers = self.t.triggers
        async with self.transaction() as tx:
            names = list(self.registry.triggers)
            await tx.connection.execute(
                delete(triggers).where(triggers.c.source == "code", triggers.c.name.not_in(names))
            )
            for trigger in self.registry.triggers.values():
                values = {
                    "source": "code",
                    "event": trigger.pattern.event,
                    "conditions": self.check_json("The conditions", _plain(trigger.pattern.where)),
                    "task": trigger.task.name,
                    "inputs": None if callable(trigger.inputs) else dump_mapping(trigger.inputs),
                }
                new = {"name": trigger.name, "enabled": True, **values}
                if not await self.storage.insert_or_ignore(tx.connection, triggers, new):
                    result = await tx.connection.execute(
                        triggers.update()
                        .where(triggers.c.name == trigger.name, triggers.c.source == "code")
                        .values(**values)
                    )
                    if result.rowcount == 0:
                        raise ConfigurationError(
                            f"A trigger named {trigger.name!r} was created at runtime. Rename the one in the code"
                        )

    async def create_trigger(
        self, name: str, pattern: EventPattern, task: Task[Any, Any], inputs: Mapping[str, Any]
    ) -> Trigger:
        """Create a trigger while the application runs."""
        values = {
            "name": _limit_text("The name of the trigger", name, 400),
            "source": "runtime",
            "event": pattern.event,
            "conditions": self.check_json("The conditions", _plain(pattern.where)),
            "task": task.name,
            "inputs": self.check_json("The inputs", dump_mapping(inputs)),
            "enabled": True,
        }
        async with self.transaction() as tx:
            if not await self.storage.insert_or_ignore(tx.connection, self.t.triggers, values):
                raise InvalidInputError(f"A trigger named {name!r} already exists")
        return Trigger.model_validate(values)

    async def update_trigger(
        self,
        name: str,
        *,
        enabled: bool | None = None,
        pattern: EventPattern | None = None,
        inputs: Mapping[str, Any] | None = None,
    ) -> Trigger:
        """Change a trigger. For a trigger declared in code, only `enabled` can change."""
        triggers = self.t.triggers
        changes: dict[str, Any] = {}
        if pattern is not None:
            changes.update(event=pattern.event, conditions=self.check_json("The conditions", _plain(pattern.where)))
        if inputs is not None:
            changes["inputs"] = self.check_json("The inputs", dump_mapping(inputs))
        async with self.transaction() as tx:
            statement = select(triggers).where(triggers.c.name == name).with_for_update()
            row = (await tx.connection.execute(statement)).mappings().first()
            if row is None:
                raise NotFoundError(f"No trigger named {name!r}")
            if changes and row["source"] == "code":
                raise InvalidStateError(f"Trigger {name!r} is declared in code. Only enabled can change")
            if enabled is not None:
                changes["enabled"] = enabled
            if changes:
                await tx.connection.execute(triggers.update().where(triggers.c.name == name).values(**changes))
            return Trigger.model_validate({**row, **changes})

    async def delete_trigger(self, name: str) -> None:
        """Delete a trigger that was created while the application ran."""
        triggers = self.t.triggers
        async with self.transaction() as tx:
            result = await tx.connection.execute(
                delete(triggers).where(triggers.c.name == name, triggers.c.source == "runtime")
            )
            if result.rowcount == 0:
                raise NotFoundError(f"No trigger named {name!r} was created at runtime")

    async def list_triggers(self) -> list[Trigger]:
        """Return every trigger."""
        async with self.storage.read() as connection:
            rows = (await connection.execute(select(self.t.triggers).order_by(self.t.triggers.c.name))).mappings()
            return [Trigger.model_validate(dict(row)) for row in rows]

    # Schedules

    async def save_schedule(
        self,
        task: Task[Any, Any],
        inputs: dict[str, Any],
        recurrence: Recurrence,
        *,
        key: str | None,
        on_missed: MissedRule,
        context: Mapping[str, Any] | None,
        start_within: timedelta | None = None,
        session: Session | None = None,
    ) -> Schedule:
        """Create a schedule, or update the one with the same key."""
        if on_missed not in ("skip", "run_once"):
            raise InvalidInputError(f"Unknown on_missed rule {on_missed!r}")
        schedules = self.t.schedules
        definition = {
            "task": task.name,
            "inputs": self.check_json(f"The inputs of task {task.name!r}", inputs),
            "context": self.check_context(context),
            "on_missed": on_missed,
            "start_within_seconds": start_within.total_seconds() if start_within else None,
            **_recurrence_values(recurrence),
        }
        async with self.transaction(session) as tx:
            tx.signals.add(SCHEDULES_SIGNAL)
            values = {
                "id": new_id(),
                "key": _limit_text("The key", key, 500),
                "enabled": True,
                "next_at": recurrence.first(tx.now),
                **definition,
            }
            if await self.storage.insert_or_ignore(tx.connection, schedules, values):
                return Schedule.model_validate(values)
            statement = select(schedules).where(schedules.c.key == key).with_for_update()
            row = (await tx.connection.execute(statement)).mappings().one()
            changes: dict[str, Any] = dict(definition)
            timing = ("at", "every_seconds", "cron", "timezone")
            if any(row[name] != definition[name] for name in timing):
                # The application declares its schedules at each start. An unchanged declaration must
                # not move the next time, resume a paused schedule or repeat a finished one.
                changes.update(next_at=values["next_at"], enabled=True)
            await tx.connection.execute(schedules.update().where(schedules.c.id == row["id"]).values(**changes))
            return Schedule.model_validate({**row, **changes})

    async def update_schedule(
        self, schedule_id: str, *, enabled: bool | None = None, recurrence: Recurrence | None = None
    ) -> Schedule:
        """Pause, resume or change a schedule."""
        schedules = self.t.schedules
        async with self.transaction() as tx:
            tx.signals.add(SCHEDULES_SIGNAL)
            statement = select(schedules).where(schedules.c.id == schedule_id).with_for_update()
            row = (await tx.connection.execute(statement)).mappings().first()
            if row is None:
                raise NotFoundError(f"No schedule {schedule_id}")
            changes: dict[str, Any] = {}
            if recurrence is not None:
                changes = {**_recurrence_values(recurrence), "next_at": recurrence.first(tx.now)}
                if row["next_at"] is None:
                    changes["enabled"] = True  # The schedule was finished, not paused.
            elif enabled and not row["enabled"]:
                current = _recurrence(row)
                if row["next_at"] is None:
                    raise InvalidStateError(f"Schedule {schedule_id} is finished. Give it a new time")
                # Times that passed during the pause were not missed. The operator chose to skip them.
                if row["next_at"] <= tx.now:
                    changes["next_at"] = current.after(row["next_at"], tx.now)
                    if changes["next_at"] is None:
                        raise InvalidStateError(f"The time of schedule {schedule_id} has passed. Give it a new time")
            if enabled is not None:
                changes["enabled"] = enabled
            if changes:
                await tx.connection.execute(schedules.update().where(schedules.c.id == schedule_id).values(**changes))
            return Schedule.model_validate({**row, **changes})

    async def delete_schedule(self, schedule_id: str) -> None:
        """Delete a schedule. Its runs remain."""
        schedules = self.t.schedules
        async with self.transaction() as tx:
            result = await tx.connection.execute(delete(schedules).where(schedules.c.id == schedule_id))
            if result.rowcount == 0:
                raise NotFoundError(f"No schedule {schedule_id}")

    async def list_schedules(self) -> list[Schedule]:
        """Return every schedule."""
        async with self.storage.read() as connection:
            rows = (await connection.execute(select(self.t.schedules).order_by(self.t.schedules.c.id))).mappings()
            return [Schedule.model_validate(dict(row)) for row in rows]

    async def next_schedule_time(self) -> datetime | None:
        """Return the earliest time at which a schedule is due."""
        schedules = self.t.schedules
        async with self.storage.read() as connection:
            statement = select(func.min(schedules.c.next_at)).where(schedules.c.enabled.is_(True))
            return (await connection.execute(statement)).scalar()

    async def _due_schedule(self, connection: AsyncConnection, failed: Sequence[str], *, lock: bool) -> Any:  # noqa: ANN401
        schedules = self.t.schedules
        statement = (
            select(schedules)
            .where(schedules.c.enabled.is_(True), schedules.c.next_at <= self.clock(), schedules.c.id.not_in(failed))
            .order_by(schedules.c.next_at)
            .limit(1)
        )
        if lock:
            statement = statement.with_for_update(skip_locked=True)
        return (await connection.execute(statement)).mappings().first()

    async def start_due_schedules(self) -> int:
        """Start the task of each schedule that is due. Return the number of schedules."""
        count = 0
        failed: list[str] = []
        while True:
            async with self.storage.read() as connection:
                if await self._due_schedule(connection, failed, lock=False) is None:
                    return count
            schedule_id: str | None = None
            try:
                async with self.transaction() as tx:
                    row = await self._due_schedule(tx.connection, failed, lock=True)
                    if row is None:
                        return count
                    schedule_id = row["id"]
                    await self._start_schedule(tx, row)
                    count += 1
            except Exception:
                if schedule_id is None:
                    raise
                # The other schedules must not wait for this one. The next call tries it again.
                logger.exception("Schedule %s could not be processed", schedule_id)
                failed.append(schedule_id)

    async def _start_schedule(self, tx: Transaction, row: RowMapping) -> None:
        late = tx.now - row["next_at"] > timedelta(seconds=self.settings.schedule_grace_seconds)
        payload = {"schedule_id": row["id"], "key": row["key"], "task": row["task"], "time": row["next_at"].isoformat()}
        if late and row["on_missed"] == "skip":
            outcome = "missed"
            logger.warning("Schedule %s of task %s missed %s", row["id"], row["task"], row["next_at"])
            name = f"{LIBRARY_EVENT_PREFIX}schedule.missed"
            await self._insert_event(tx, name, row["id"], payload, row["context"], library=True)
        else:
            try:
                task = self.task(row["task"])
                inputs = self.check_json("The inputs", task.bind_json(row["inputs"]))
                _concurrency_slot(task, inputs)
                outcome = "started"
            except Exception:  # A validator of an input is application code.
                logger.exception("Schedule %s could not start task %s", row["id"], row["task"])
                outcome = "invalid"
            else:
                seconds = row["start_within_seconds"]
                await self.insert_run(
                    tx,
                    task,
                    inputs,
                    context=row["context"],
                    schedule_id=row["id"],
                    start_within=timedelta(seconds=seconds) if seconds is not None else None,
                )
        following = _recurrence(row).after(row["next_at"], tx.now)
        schedules = self.t.schedules
        await tx.connection.execute(
            schedules.update()
            .where(schedules.c.id == row["id"])
            .values(next_at=following, enabled=following is not None, last_at=tx.now, last_outcome=outcome)
        )

    # Reading

    async def _run_row(self, connection: AsyncConnection, run_id: str, *, lock: bool = False) -> RowMapping | None:
        runs = self.t.runs
        statement = select(runs).where(runs.c.id == run_id)
        if lock:
            statement = statement.with_for_update()
        return (await connection.execute(statement)).mappings().first()

    async def get_run(self, run_id: str) -> Run:
        """Return one run."""
        async with self.storage.read() as connection:
            row = await self._run_row(connection, run_id)
        if row is None:
            raise NotFoundError(f"No run {run_id}")
        return _run(row)

    async def list_runs(
        self,
        *,
        task: str | None = None,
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
        """Return the runs that match every filter, the newest first."""
        runs = self.t.runs
        conditions: list[ColumnElement[bool]] = []
        equal = {"task": task, "state": state, "resource": resource, "event_id": event_id, "schedule_id": schedule_id}
        conditions += [runs.c[name] == value for name, value in equal.items() if value is not None]
        for name, value in (context or {}).items():
            conditions.append(_context_filter(runs.c.context[name], str(value)))
        if created_after is not None:
            conditions.append(runs.c.created_at >= created_after)
        if created_before is not None:
            conditions.append(runs.c.created_at < created_before)
        if top_level:
            conditions.append(runs.c.parent_id.is_(None))
        if before is not None:
            conditions.append(runs.c.id < before)
        async with self.storage.read() as connection:
            statement = select(runs).where(*conditions).order_by(runs.c.id.desc()).limit(limit)
            return [_run(row) for row in (await connection.execute(statement)).mappings()]

    async def get_children(self, run_id: str) -> list[Run]:
        """Return the direct children of a run, the oldest first."""
        runs = self.t.runs
        async with self.storage.read() as connection:
            statement = select(runs).where(runs.c.parent_id == run_id).order_by(runs.c.id)
            return [_run(row) for row in (await connection.execute(statement)).mappings()]

    async def get_tree(self, run_id: str) -> RunTree:
        """Return a run with all its descendants."""
        runs = self.t.runs
        root_id = (await self.get_run(run_id)).root_id
        async with self.storage.read() as connection:
            statement = select(runs).where(runs.c.root_id == root_id).order_by(runs.c.id)
            nodes = [RunTree(run=_run(row)) for row in (await connection.execute(statement)).mappings()]
        by_id = {node.run.id: node for node in nodes}
        for node in nodes:
            if node.run.parent_id in by_id:
                by_id[node.run.parent_id].children.append(node)
        return by_id[run_id]

    async def get_logs(self, run_id: str, *, after: int = 0, limit: int = 1000) -> list[LogRecord]:
        """Return the logs of a run, the oldest first."""
        logs = self.t.logs
        async with self.storage.read() as connection:
            statement = select(logs).where(logs.c.run_id == run_id, logs.c.id > after).order_by(logs.c.id).limit(limit)
            return [LogRecord.model_validate(dict(row)) for row in (await connection.execute(statement)).mappings()]

    async def get_attempts(self, run_id: str) -> list[Attempt]:
        """Return the attempts of a run, the oldest first."""
        attempts = self.t.attempts
        async with self.storage.read() as connection:
            statement = select(attempts).where(attempts.c.run_id == run_id).order_by(attempts.c.number)
            return [Attempt.model_validate(dict(row)) for row in (await connection.execute(statement)).mappings()]

    async def list_workers(self) -> list[WorkerInfo]:
        """Return the workers that connected during the last days."""
        workers = self.t.workers
        now = self.clock()
        async with self.storage.read() as connection:
            rows = (await connection.execute(select(workers).order_by(workers.c.name, workers.c.id))).mappings()
            return [
                WorkerInfo(
                    **row,
                    connected=row["stopped_at"] is None and now - row["last_seen_at"] < _WORKER_CONNECTED,
                )
                for row in rows
            ]

    async def queue_statistics(self) -> list[QueueStatistics]:
        """Return the priority of each queue and the number of its open runs, the highest priority first."""
        runs = self.t.runs
        now = self.clock()
        waiting = and_(runs.c.state == RunState.PENDING, runs.c.available_at <= now)

        def total(condition: ColumnElement[bool]) -> ColumnElement[int]:
            return func.coalesce(func.sum(case((condition, 1), else_=0)), 0)

        statement = (
            select(
                runs.c.queue,
                total(waiting).label("waiting"),
                total(and_(runs.c.state == RunState.PENDING, runs.c.available_at > now)).label("scheduled"),
                total(runs.c.state == RunState.RUNNING).label("running"),
                total(runs.c.state == RunState.BLOCKED).label("blocked"),
                func.min(case((waiting, runs.c.available_at))).label("oldest"),
            )
            .where(runs.c.state.in_(_OPEN_STATES))
            .group_by(runs.c.queue)
        )
        async with self.storage.read() as connection:
            rows = (await connection.execute(statement)).mappings().all()
        declared = self.registry.queues.values()
        statistics = {queue.name: QueueStatistics(queue=queue.name, priority=queue.priority) for queue in declared}
        for row in rows:
            statistics[row["queue"]] = QueueStatistics(
                queue=row["queue"],
                priority=self._queue_priority(row["queue"]),
                waiting=row["waiting"],
                scheduled=row["scheduled"],
                running=row["running"],
                blocked=row["blocked"],
                oldest_waiting_seconds=(now - row["oldest"]).total_seconds() if row["oldest"] else None,
            )
        return sorted(statistics.values(), key=lambda queue: (-queue.priority, queue.queue))

    # Retention

    async def delete_old_records(self) -> int:
        """Delete finished runs and processed events that are older than the settings allow."""
        t = self.t
        count = 0
        if self.settings.keep_runs is not None:
            member = t.runs.alias("member")
            cutoff = self.clock() - self.settings.keep_runs
            unfinished = select(member.c.id).where(member.c.root_id == t.runs.c.id, member.c.finished_at.is_(None))
            old_roots = (
                select(t.runs.c.id)
                .where(t.runs.c.parent_id.is_(None), t.runs.c.finished_at < cutoff, ~unfinished.exists())
                .limit(_DELETE_BATCH)
            )
            count += await self._delete_batches(old_roots, self._delete_trees)
        if self.settings.keep_events is not None:
            cutoff = self.clock() - self.settings.keep_events
            needed = select(t.runs.c.id).where(t.runs.c.event_id == t.events.c.id, t.runs.c.finished_at.is_(None))
            old_events = (
                select(t.events.c.id)
                .where(t.events.c.processed_at.is_not(None), t.events.c.created_at < cutoff, ~needed.exists())
                .limit(_DELETE_BATCH)
            )
            count += await self._delete_batches(old_events, self._delete_events)
        async with self.transaction() as tx:
            if self.settings.keep_runs is not None:
                # A schedule with a key remains, because the next declaration would start it again.
                finished = and_(t.schedules.c.next_at.is_(None), t.schedules.c.key.is_(None))
                old = t.schedules.c.last_at < tx.now - self.settings.keep_runs
                await tx.connection.execute(delete(t.schedules).where(finished, old))
            await tx.connection.execute(delete(t.workers).where(t.workers.c.last_seen_at < tx.now - _KEEP_WORKERS))
        return count

    async def _delete_batches(self, statement: Any, remove: Callable[..., Any]) -> int:  # noqa: ANN401 - SQLAlchemy
        count = 0
        while True:
            async with self.transaction() as tx:
                ids = list((await tx.connection.execute(statement)).scalars())
                if ids:
                    await remove(tx.connection, ids)
            count += len(ids)
            if len(ids) < _DELETE_BATCH:
                return count

    async def _delete_trees(self, connection: AsyncConnection, root_ids: Sequence[str]) -> None:
        runs = self.t.runs
        run_ids = select(runs.c.id).where(runs.c.root_id.in_(root_ids))
        for table in (self.t.logs, self.t.attempts):
            await connection.execute(delete(table).where(table.c.run_id.in_(run_ids)))
        await connection.execute(delete(runs).where(runs.c.root_id.in_(root_ids)))

    async def _delete_events(self, connection: AsyncConnection, event_ids: Sequence[str]) -> None:
        matches: Table = self.t.trigger_matches
        await connection.execute(delete(matches).where(matches.c.event_id.in_(event_ids)))
        await connection.execute(delete(self.t.events).where(self.t.events.c.id.in_(event_ids)))


def _context_filter(field: Any, value: str) -> ColumnElement[bool]:  # noqa: ANN401 - SQLAlchemy
    condition = cast(field.as_string(), String) == value
    if value in ("true", "false"):
        # SQLite returns 1 or 0 for a boolean.
        condition = or_(condition, field.as_boolean().is_(value == "true"))
    return condition


def _run(row: Mapping[str, Any]) -> Run:
    return Run.model_validate({**row, "progress": row["progress"] or {}})


def _plain(where: Mapping[str, Any]) -> dict[str, Any]:
    return {path: list(value) if isinstance(value, set | frozenset) else value for path, value in where.items()}


def _recurrence_values(recurrence: Recurrence) -> dict[str, Any]:
    return {
        "at": recurrence.at,
        "every_seconds": recurrence.every.total_seconds() if recurrence.every else None,
        "cron": recurrence.cron,
        "timezone": recurrence.timezone,
    }


def _recurrence(row: Mapping[str, Any]) -> Recurrence:
    every = row["every_seconds"]
    return Recurrence(
        at=row["at"],
        every=timedelta(seconds=every) if every is not None else None,
        cron=row["cron"],
        timezone=row["timezone"],
    )
