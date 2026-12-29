"""The checkpoint of a run, and the check of a lease by the application."""

import asyncio
import sqlite3
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from stafett import InvalidInputError, LeaseLostError, RunContext, RunState, TaskApp
from stafett.plugins import Storage
from stafett.storage import PostgreSQLStorage, SQLStorage
from stafett.testing import Clock, running_in_memory

from .helpers import OTHER_WORKER, WORKER, running


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task(on_worker_lost="retry")
    async def safe(ctx: RunContext) -> None: ...

    return app


async def test_next_attempt_receives_the_checkpoint() -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task(retries=1)
    async def backup(ctx: RunContext) -> list[Any]:
        if ctx.checkpoint is None:
            await ctx.save_checkpoint({"job": "first"})
            await ctx.save_checkpoint({"job": "second"})
            assert ctx.checkpoint == {"job": "second"}
            raise RuntimeError
        return [ctx.attempt, ctx.checkpoint]

    async with running_in_memory(app) as tester:
        run = await tester.run(backup)

    assert run.result == [2, {"job": "second"}]


async def test_checkpoint_is_saved_before_the_task_continues() -> None:
    app: TaskApp[Any] = TaskApp()
    saved: list[Any] = []

    @app.task()
    async def backup(ctx: RunContext) -> None:
        await ctx.save_checkpoint({"job": "one"})
        saved.append((await app.get_run(ctx.run_id)).checkpoint)

    async with running_in_memory(app) as tester:
        await tester.run(backup)

    assert saved == [{"job": "one"}]


async def test_checkpoint_must_be_json() -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def backup(ctx: RunContext) -> None:
        await ctx.save_checkpoint({"job": object()})

    async with running_in_memory(app) as tester:
        run = await tester.run(backup)

    assert run.error is not None
    assert run.error.type == InvalidInputError.__name__


async def test_checkpoint_survives_the_loss_of_the_worker(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["safe"])
        await harness.claimed()
        await harness.engine.report(WORKER, run.id, 1, checkpoint={"job": "one"})
        await harness.engine.report(WORKER, run.id, 1)
        await harness.lose_worker()

        assert (await harness.claimed(OTHER_WORKER)).checkpoint == {"job": "one"}


async def test_late_worker_cannot_replace_the_checkpoint(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["safe"])
        await harness.claimed()
        await harness.lose_worker()

        with pytest.raises(LeaseLostError):
            await harness.engine.report(WORKER, run.id, 1, checkpoint={"job": "late"})
        assert (await tasks.get_run(run.id)).checkpoint is None


async def test_check_lease_accepts_only_the_current_attempt(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["safe"], resource="device-1")
        with pytest.raises(LeaseLostError):
            await tasks.check_lease(run.id, 0, worker=WORKER.name)
        await harness.claimed()

        assert (await tasks.check_lease(run.id, 1, worker=WORKER.name)).resource == "device-1"
        for run_id, attempt, worker in (
            (run.id, 2, WORKER.name),
            (run.id, 1, OTHER_WORKER.name),
            ("unknown", 1, WORKER.name),
        ):
            with pytest.raises(LeaseLostError):
                await tasks.check_lease(run_id, attempt, worker=worker)

        # The lease ended, but the recovery loop did not process the run yet.
        clock.advance(timedelta(seconds=46))
        with pytest.raises(LeaseLostError):
            await tasks.check_lease(run.id, 1, worker=WORKER.name)
        await harness.engine.recover_lost_runs()
        await harness.claimed(OTHER_WORKER)
        with pytest.raises(LeaseLostError):
            await tasks.check_lease(run.id, 1, worker=WORKER.name)


@pytest.mark.parametrize("database", ["postgresql"], indirect=True)
async def test_check_lease_in_a_transaction_blocks_the_recovery(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    assert isinstance(storage, PostgreSQLStorage)
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["safe"])
        await harness.claimed()

        async with AsyncSession(storage.engine) as session:
            await tasks.check_lease(run.id, 1, worker=WORKER.name, session=session)
            clock.advance(timedelta(seconds=46))
            await harness.engine.recover_lost_runs()
            assert (await tasks.get_run(run.id)).state is RunState.RUNNING
            await session.commit()

        await harness.engine.recover_lost_runs()
        assert (await tasks.get_run(run.id)).state is RunState.PENDING


async def test_tables_of_version_1_are_updated(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    storage = SQLStorage(engine)
    await storage.migrate()

    def restore_version_1() -> None:
        with sqlite3.connect(path) as connection:
            connection.execute("ALTER TABLE stafett_runs DROP COLUMN checkpoint")
            connection.execute("UPDATE stafett_meta SET value = '1' WHERE key = 'schema_version'")
        connection.close()

    await asyncio.to_thread(restore_version_1)
    await storage.migrate()
    await storage.migrate()

    await storage.check()
    async with engine.connect() as connection:
        await connection.execute(text("SELECT checkpoint FROM stafett_runs"))
    await engine.dispose()


async def test_tables_of_version_1_are_updated_on_postgresql(postgres_url: str) -> None:
    schema = 'Upgrade "test"'
    engine = create_async_engine(postgres_url)
    storage = SQLStorage(engine, schema=schema)
    quoted = '"Upgrade ""test"""'
    async with engine.begin() as connection:
        await connection.execute(text(f"DROP SCHEMA IF EXISTS {quoted} CASCADE"))
    await storage.migrate()
    async with engine.begin() as connection:
        await connection.execute(text(f"ALTER TABLE {quoted}.stafett_runs DROP COLUMN checkpoint"))
        await connection.execute(text(f"UPDATE {quoted}.stafett_meta SET value = '1'"))

    await storage.migrate()

    await storage.check()
    async with engine.begin() as connection:
        await connection.execute(text(f"SELECT checkpoint FROM {quoted}.stafett_runs"))
        await connection.execute(text(f"DROP SCHEMA {quoted} CASCADE"))
    await engine.dispose()
