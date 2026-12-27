import logging
from datetime import timedelta
from typing import Any

import pytest

from stafett import NotFoundError, RunContext, RunState, TaskApp, on_event
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import WORKER, running

DAYS = timedelta(days=1)


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task(queue="slow", on_worker_lost="wait_for_operator")
    async def work(ctx: RunContext) -> None: ...

    app.trigger(on_event("go"), start=work)
    return app


async def test_old_records_are_deleted_but_open_runs_remain(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    work = tasks.tasks["work"]
    async with running(tasks, storage, clock) as harness:
        old_event = await tasks.publish("old")
        parent = await tasks.start(work)
        await harness.claimed(queues=["slow"])
        child = await harness.engine.start_child(WORKER, parent.id, 1, "a", "work", {})
        await harness.engine.complete(WORKER, parent.id, 1, "succeeded")
        finished = await tasks.start(work)
        await tasks.cancel(finished.id)
        open_event = await tasks.publish("go")
        await harness.server.maintain()
        clock.advance(31 * DAYS)
        recent = await tasks.start(work)
        await tasks.cancel(recent.id)

        await harness.engine.delete_old_records()

        for run_id in (finished.id,):
            with pytest.raises(NotFoundError):
                await tasks.get_run(run_id)
        with pytest.raises(NotFoundError):
            await tasks.get_event(old_event.id)
        remaining = {run.id for run in await tasks.list_runs()}
        assert {parent.id, child.id, recent.id} < remaining
        assert (await tasks.get_event(open_event.id)).matches[0].run_id in remaining


async def test_queue_statistics(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    work = tasks.tasks["work"]
    async with running(tasks, storage, clock) as harness:
        for _ in range(3):
            await tasks.start(work)
        await tasks.start(work, at=clock() + DAYS)
        await harness.claimed(queues=["slow"])
        clock.advance(timedelta(seconds=20))

        (queue,) = await tasks.queue_statistics()

        assert (queue.queue, queue.waiting, queue.running, queue.blocked) == ("slow", 2, 1, 0)
        assert queue.oldest_waiting_seconds == pytest.approx(20)
        assert [run.state for run in await tasks.list_runs(state=RunState.RUNNING)] == [RunState.RUNNING]


async def test_log_messages_identify_the_run(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, caplog: pytest.LogCaptureFixture
) -> None:
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["work"])
        await harness.claimed(queues=["slow"])
        with caplog.at_level(logging.INFO, "stafett"):
            await harness.lose_worker()

    assert any(run.id in record.getMessage() for record in caplog.records)
