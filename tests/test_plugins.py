import asyncio
import time
from collections.abc import AsyncGenerator, Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from stafett import ConfigurationError, Run, RunContext, RunState, Settings, TaskApp, on_event
from stafett.auth import WorkerTokens
from stafett.delivery import DatabaseDelivery
from stafett.plugins import Delivery, Storage, WorkerAuth, WorkerIdentity, load
from stafett.redis import RedisDelivery
from stafett.storage import PostgreSQLStorage, SQLiteStorage, SQLStorage
from stafett.testing import Clock, DeliverySuite, StorageSuite, WorkerAuthSuite, running_in_memory

from .helpers import running


class TestStorage(StorageSuite):
    """Runs on SQLite and PostgreSQL through the fixture `storage` of conftest.py."""


class TestDatabaseDelivery(DeliverySuite):
    @pytest.fixture
    def delivery(self) -> Delivery:
        return DatabaseDelivery()


class TestRedisDelivery(DeliverySuite):
    @pytest.fixture
    async def delivery(self, redis_url: str, tmp_path: Path) -> AsyncGenerator[Delivery]:
        delivery = RedisDelivery(redis_url, prefix=f"{tmp_path}:")
        await delivery.start()
        yield delivery
        await delivery.stop()


class TestWorkerTokens(WorkerAuthSuite):
    @pytest.fixture
    def worker_auth(self, storage: Storage, clock: Clock) -> WorkerAuth:
        tokens = WorkerTokens()
        tokens.bind(storage, clock)
        return tokens

    @pytest.fixture
    async def valid_headers(self, worker_auth: WorkerTokens) -> Mapping[str, str]:
        return {"authorization": f"Bearer {await worker_auth.create('agent', queues=['agent'])}"}


async def test_run_starts_while_redis_is_unavailable(storage: Storage, clock: Clock) -> None:
    tasks: TaskApp[Any] = TaskApp()

    @tasks.task()
    async def work(ctx: RunContext) -> str:
        return "done"

    async with (
        running(tasks, storage, clock, delivery=RedisDelivery("redis://127.0.0.1:1/0")),
        tasks.in_process_worker(),
    ):
        run = await tasks.wait((await tasks.start(work)).id, 10)

    assert run.result == "done"


async def test_missing_tables_are_reported(tmp_path: Path) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'empty.db'}")
    tasks: TaskApp[Any] = TaskApp()
    tasks.configure(storage=SQLStorage(engine))

    with pytest.raises(ConfigurationError, match="migrate"):
        async with tasks.running():
            pass
    await engine.dispose()


async def test_two_table_prefixes_share_a_database(tmp_path: Path) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'shared.db'}")
    first, second = SQLStorage(engine, table_prefix="a_"), SQLStorage(engine, table_prefix="b_")
    await first.migrate()
    await second.migrate()
    async with first.begin() as connection:
        await connection.execute(first.tables.meta.insert().values(key="only", value="first"))

    async with second.read() as connection:
        found = await connection.execute(select(second.tables.meta).where(second.tables.meta.c.key == "only"))
        assert found.first() is None
    await engine.dispose()


def test_several_server_processes_need_plugins_that_support_them() -> None:
    tasks: TaskApp[Any] = TaskApp()
    sqlite = SQLStorage(create_async_engine("sqlite+aiosqlite:///:memory:"))

    with pytest.raises(ConfigurationError, match="SQLiteStorage"):
        tasks.configure(storage=sqlite, settings=Settings(server_processes=2))


def test_unsupported_database_is_refused() -> None:
    class Engine:
        class dialect:
            name = "oracle"

    with pytest.raises(ConfigurationError, match="oracle"):
        SQLStorage(Engine())  # ty: ignore[invalid-argument-type]


def test_plugins_are_found_by_name() -> None:
    assert load("stafett.storage", "sqlite") is SQLiteStorage
    assert load("stafett.storage", "postgresql") is PostgreSQLStorage
    assert load("stafett.delivery", "redis") is RedisDelivery
    assert load("stafett.worker_auth", "tokens") is WorkerTokens
    with pytest.raises(ConfigurationError, match="database, redis"):
        load("stafett.delivery", "kafka")


def test_identity_limits() -> None:
    identity = WorkerIdentity("w", queues=frozenset({"q"}), tasks=frozenset({"t"}), events=frozenset({"a.*", "b"}))

    assert (identity.may_use_queue("q"), identity.may_use_queue("other")) == (True, False)
    assert (identity.may_start("t", "q"), identity.may_start("t", "other")) == (True, False)
    assert [identity.may_publish(name) for name in ("a.x", "b", "b.x", "c")] == [True, True, False, False]


async def test_task_tester_controls_the_time() -> None:
    tasks: TaskApp[str] = TaskApp()
    seen: list[str] = []

    @tasks.task(retries=1, retry_delay=3600)
    async def work(ctx: RunContext[str], value: int = 0) -> str:
        seen.append(f"{ctx.resources}{ctx.attempt}")
        if ctx.attempt == 1:
            raise ValueError
        return ctx.resources

    tasks.trigger(on_event("stafett.run.succeeded", where={"payload.task": "unknown"}), start=work)
    started = time.monotonic()
    async with running_in_memory(tasks, resources={tasks: "fake"}) as tester:
        run = await tasks.start(work)
        await tester.settle()
        assert (await tasks.get_run(run.id)).state is RunState.PENDING

        await tester.advance(timedelta(hours=1))
        finished: Run = await tasks.get_run(run.id)

    assert (finished.result, seen) == ("fake", ["fake1", "fake2"])
    assert time.monotonic() - started < 10
    with pytest.raises(ConfigurationError):  # The TaskApp is again as it was before the test.
        await tasks.start(work)


async def test_two_testers_do_not_share_state() -> None:
    tasks: TaskApp[Any] = TaskApp()

    @tasks.task()
    async def work(ctx: RunContext) -> None:
        await asyncio.sleep(0)

    for _ in range(2):
        async with running_in_memory(tasks) as tester:
            await tester.run(work, key="same")
            assert len(await tasks.list_runs()) == 1
