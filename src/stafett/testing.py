"""Tools to test tasks in memory, and the shared test suites for plugins."""

import asyncio
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, ParamSpec, TypeVar

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine

from ._app import TaskApp
from ._models import Run, RunState, Settings, new_id
from ._tasks import Task
from .auth import WorkerTokens
from .plugins import Delivery, Storage, WorkerAuth
from .storage import SQLStorage

P = ParamSpec("P")
T = TypeVar("T")

_TEST_SETTINGS = Settings(
    # The clock of a test can move by days while a run executes.
    lease_seconds=10 * 365 * 86_400,
    confirm_seconds=10 * 365 * 86_400,
    report_interval_seconds=0.02,
    poll_interval_seconds=0.02,
    maintenance_interval_seconds=0.02,
)


class Clock:
    """A clock that changes only when a test moves it."""

    def __init__(self, now: datetime | None = None) -> None:
        self.now = now or datetime.now(UTC)

    def __call__(self) -> datetime:
        """Return the current time of the test."""
        return self.now

    def advance(self, duration: timedelta) -> None:
        """Move the time forward."""
        self.now += duration


class TaskTester:
    """Runs the tasks of an application in memory. Create one with `running_in_memory`."""

    def __init__(self, tasks: TaskApp[Any], clock: Clock) -> None:
        self.tasks = tasks
        self.clock = clock

    async def run(self, task: Task[P, T], *args: Any, **kwargs: Any) -> Run:  # noqa: ANN401
        """Start a task, wait until it is finished and return its run. Accepts the options of `start`."""
        run = await self.tasks.start(task, *args, **kwargs)
        return await self.tasks.wait(run.id, 10)

    async def settle(self, seconds: float = 10) -> None:
        """Wait until no event is new and no run is waiting or executing.

        Runs with a later start time and runs that wait for an operator do not count.
        """
        server = self.tasks._configured()
        tables = server.engine.t
        async with asyncio.timeout(seconds):
            while True:
                await server.maintain()
                async with server.storage.read() as connection:
                    events = select(func.count()).where(tables.events.c.processed_at.is_(None))
                    runs = select(func.count()).where(
                        (tables.runs.c.state == RunState.RUNNING)
                        | ((tables.runs.c.state == RunState.PENDING) & (tables.runs.c.available_at <= self.clock()))
                    )
                    open_count = [(await connection.execute(statement)).scalar_one() for statement in (events, runs)]
                if not any(open_count):
                    return
                await asyncio.sleep(0.01)

    async def advance(self, duration: timedelta) -> None:
        """Move the clock forward, then wait until everything that became due is finished."""
        await self.settle()
        self.clock.advance(duration)
        await self.settle()


@asynccontextmanager
async def running_in_memory(
    tasks: TaskApp[Any], *, resources: Mapping[TaskApp[Any], Any] | None = None, now: datetime | None = None
) -> AsyncGenerator[TaskTester]:
    """Run a TaskApp with an in-memory database and one worker for all its queues.

    The configuration of the TaskApp is replaced during the test and restored afterwards.

    Args:
        tasks: The TaskApp of the application.
        resources: Substitute resources for each TaskApp. Its lifespan is then not used.
        now: Time at which the clock of the test starts.
    """
    clock = Clock(now)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    storage = SQLStorage(engine)
    await storage.migrate()
    previous, tasks._server = tasks._server, None
    try:
        tasks.configure(storage=storage, worker_auth=WorkerTokens(), settings=_TEST_SETTINGS, clock=clock)
        server = tasks._configured()
        await server.start()
        try:
            queues = sorted({task.options.queue for task in tasks.tasks.values()}) or ["default"]
            async with tasks.in_process_worker(queues=queues, grace_seconds=1, resources=resources):
                yield TaskTester(tasks, clock)
        finally:
            await server.stop()
    finally:
        tasks._server = previous
        await engine.dispose()


class StorageSuite:
    """Tests that each storage plugin must pass. Inherit from it and define the fixture `storage`.

    The fixture supplies a storage on an empty database, after `migrate`.
    """

    async def test_migrate_can_be_repeated(self, storage: Storage) -> None:
        """A second migration changes nothing."""
        await storage.migrate()
        await storage.check()

    async def test_transaction_is_rolled_back_after_an_error(self, storage: Storage) -> None:
        """Nothing remains of a transaction that fails."""
        meta = storage.tables.meta
        try:
            async with storage.begin() as connection:
                await connection.execute(meta.insert().values(key="suite", value="1"))
                raise RuntimeError
        except RuntimeError:
            pass
        async with storage.read() as connection:
            assert (await connection.execute(select(meta.c.value).where(meta.c.key == "suite"))).first() is None

    async def test_insert_or_ignore_reports_a_duplicate(self, storage: Storage) -> None:
        """The second insertion of a key returns False and keeps the transaction usable."""
        meta = storage.tables.meta
        async with storage.begin() as connection:
            assert await storage.insert_or_ignore(connection, meta, {"key": "suite", "value": "1"}) is True
            assert await storage.insert_or_ignore(connection, meta, {"key": "suite", "value": "2"}) is False
        async with storage.read() as connection:
            value = (await connection.execute(select(meta.c.value).where(meta.c.key == "suite"))).scalar()
        assert value == "1"

    async def test_write_transactions_do_not_lose_updates(self, storage: Storage) -> None:
        """Concurrent transactions that read, then write the same row, happen one after another."""
        meta = storage.tables.meta
        async with storage.begin() as connection:
            await connection.execute(meta.insert().values(key="suite", value="0"))

        async def increase() -> None:
            async with storage.begin() as connection:
                statement = select(meta.c.value).where(meta.c.key == "suite").with_for_update()
                value = int((await connection.execute(statement)).scalar_one())
                await connection.execute(meta.update().where(meta.c.key == "suite").values(value=str(value + 1)))

        await asyncio.gather(*(increase() for _ in range(20)))
        async with storage.read() as connection:
            assert (await connection.execute(select(meta.c.value).where(meta.c.key == "suite"))).scalar() == "20"

    async def test_lock_can_be_taken_again_after_the_transaction(self, storage: Storage) -> None:
        """A named lock ends with its transaction."""
        for _ in range(2):
            async with storage.begin() as connection:
                assert await storage.try_lock(connection, "suite") is True


class DeliverySuite:
    """Tests that each delivery plugin must pass. Inherit from it and define the fixture `delivery`.

    The fixture supplies a delivery after `start`.
    """

    async def test_ready_wakes_up_a_waiting_request(self, delivery: Delivery) -> None:
        """A request that waits returns long before its time is over."""
        waiting = asyncio.create_task(delivery.wait(["a", "b"], 10))
        await asyncio.sleep(0.05)
        await delivery.ready("b", new_id())
        await asyncio.wait_for(waiting, 5)

    async def test_ready_before_wait_is_not_lost(self, delivery: Delivery) -> None:
        """A run that is announced just before the wait ends the wait."""
        await delivery.ready("a", new_id())
        await asyncio.wait_for(delivery.wait(["a"], 10), 5)

    async def test_wait_ends_without_a_run(self, delivery: Delivery) -> None:
        """The wait ends when the time is over."""
        await asyncio.wait_for(delivery.wait(["a"], 0.05), 5)

    async def test_another_queue_does_not_end_the_wait(self, delivery: Delivery) -> None:
        """A run of another queue does not wake up the request."""
        waiting = asyncio.create_task(delivery.wait(["a"], 0.3))
        await delivery.ready("other", new_id())
        done, _ = await asyncio.wait([waiting], timeout=0.1)
        assert not done
        await waiting


class WorkerAuthSuite:
    """Tests that each worker authentication plugin must pass.

    Inherit from it and define the fixtures `worker_auth` and `valid_headers`.
    """

    async def test_valid_credentials(self, worker_auth: WorkerAuth, valid_headers: Mapping[str, str]) -> None:
        """Valid credentials return an identity with a name."""
        identity = await worker_auth.authenticate(valid_headers)
        assert identity is not None
        assert identity.name

    async def test_missing_credentials(self, worker_auth: WorkerAuth) -> None:
        """A request without credentials is refused."""
        assert await worker_auth.authenticate({}) is None

    async def test_wrong_credentials(self, worker_auth: WorkerAuth) -> None:
        """Unknown credentials are refused without an error."""
        for value in ("Bearer wrong", "Bearer ", "Bearer", "Basic d3Jvbmc6d3Jvbmc=", ""):
            assert await worker_auth.authenticate({"authorization": value}) is None
