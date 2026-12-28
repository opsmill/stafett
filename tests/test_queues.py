import logging
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

import httpx
import pytest

from stafett import ConfigurationError, Queue, RunContext, TaskApp, TaskDefinitionError
from stafett._worker import Worker
from stafett.auth import WorkerTokens
from stafett.plugins import Storage
from stafett.testing import Clock, running_in_memory

from .helpers import WORKER, running


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()
    urgent = app.queue("urgent", priority=10)
    app.queue("bulk", priority=-10)

    @app.task(queue=urgent)
    async def repair(ctx: RunContext) -> None: ...

    @app.task()
    async def check(ctx: RunContext) -> None: ...

    @app.task(queue="bulk")
    async def report(ctx: RunContext) -> None: ...

    @app.task(queue="bulk", concurrency=1)
    async def export(ctx: RunContext) -> None: ...

    return app


@pytest.mark.parametrize("queues", [["bulk", "default", "urgent"], ["urgent", "default", "bulk"]])
async def test_queue_with_the_highest_priority_is_served_first(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, queues: Sequence[str]
) -> None:
    async with running(tasks, storage, clock) as harness:
        for name in ("report", "check", "repair", "report", "check", "repair"):
            await tasks.start(tasks.tasks[name])

        claimed = [(await harness.claimed(queues=queues)).task for _ in range(6)]

    assert claimed == ["repair", "repair", "check", "check", "report", "report"]


async def test_priority_of_a_run_applies_inside_its_queue(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        first = await tasks.start(tasks.tasks["report"], priority=1)
        second = await tasks.start(tasks.tasks["report"], priority=1000)
        other = await tasks.start(tasks.tasks["repair"], priority=-1000)

        claimed = [(await harness.claimed(queues=["bulk", "urgent"])).id for _ in range(3)]

    assert claimed == [other.id, second.id, first.id]


async def test_worker_receives_only_runs_of_its_queues(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        await tasks.start(tasks.tasks["repair"])
        run = await tasks.start(tasks.tasks["report"])

        assert (await harness.claimed(queues=["bulk"])).id == run.id
        assert await harness.claim(queues=["bulk", "default"]) is None


async def test_runs_that_cannot_start_do_not_stop_the_other_queues(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock) as harness:
        await tasks.start(tasks.tasks["repair"], at=clock() + timedelta(hours=1))
        await tasks.start(tasks.tasks["export"])
        await tasks.start(tasks.tasks["export"])
        report = await tasks.start(tasks.tasks["report"])
        queues = ["urgent", "default", "bulk"]

        assert (await harness.claimed(queues=queues)).task == "export"
        assert (await harness.claimed(queues=queues)).id == report.id


async def test_new_priority_applies_to_waiting_runs(storage: Storage, clock: Clock) -> None:
    def declare(priority: int) -> TaskApp[Any]:
        app: TaskApp[Any] = TaskApp()

        @app.task(queue=app.queue("reports", priority=priority))
        async def report(ctx: RunContext) -> None: ...

        @app.task()
        async def check(ctx: RunContext) -> None: ...

        return app

    before = declare(-1)
    async with running(before, storage, clock):
        await before.start(before.tasks["check"])
        await before.start(before.tasks["report"])

    async with running(declare(1), storage, clock) as harness:
        assert (await harness.claimed(queues=["default", "reports"])).task == "report"


async def test_statistics_show_each_declared_queue_with_its_priority(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock):
        await tasks.start(tasks.tasks["check"])

        statistics = await tasks.queue_statistics()

    assert [(queue.queue, queue.priority, queue.waiting) for queue in statistics] == [
        ("urgent", 10, 0),
        ("default", 0, 1),
        ("bulk", -10, 0),
    ]


async def test_worker_lists_and_tokens_accept_queues(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    urgent = tasks.queues["urgent"]
    auth = WorkerTokens()
    async with running(tasks, storage, clock, worker_auth=auth):
        token = await tasks.create_worker_token("agent", queues=[urgent, "bulk"])
        identity = await auth.authenticate({"authorization": f"Bearer {token}"})
        assert identity is not None
        assert identity.queues == {"urgent", "bulk"}

        async with tasks.in_process_worker(queues=[urgent, "bulk", "urgent"]):
            run = await tasks.start(tasks.tasks["repair"])
            await tasks.wait(run.id, 10)
            (worker,) = await tasks.list_workers()

    assert worker.queues == ["urgent", "bulk"]


async def test_worker_logs_its_queues_and_those_without_a_task(
    tasks: TaskApp[Any], caplog: pytest.LogCaptureFixture
) -> None:
    async with running_in_memory(tasks):
        with caplog.at_level(logging.INFO, "stafett"):
            async with tasks.in_process_worker(queues=["urgent", "urgnet"]):
                pass

    messages = [record.getMessage() for record in caplog.records]
    assert "Worker in-process receives runs from the queues: urgent, urgnet" in messages
    assert "Worker in-process serves the queue 'urgnet', but no declared task uses it" in messages


@pytest.mark.parametrize("queues", [[], "default", Queue("default")])
async def test_worker_without_a_list_of_queues_is_refused(tasks: TaskApp[Any], queues: Any) -> None:  # noqa: ANN401
    async with httpx.AsyncClient() as http:
        with pytest.raises(ConfigurationError):
            Worker(tasks, http, queues=queues)


def test_invalid_queues_are_refused(tasks: TaskApp[Any]) -> None:
    for name, priority in (("urgent", 10), ("", 0), ("q" * 201, 0), ("large", 2**31)):
        with pytest.raises(TaskDefinitionError):
            tasks.queue(name, priority=priority)
    assert "large" not in tasks.queues


def test_include_adds_queues_and_refuses_another_priority() -> None:
    app: TaskApp[Any] = TaskApp()
    app.queue("shared", priority=1)
    same: TaskApp[Any] = TaskApp()
    same.queue("shared", priority=1)
    same.queue("agent", priority=5)
    app.include(same)
    assert app.queues == {"shared": Queue("shared", 1), "agent": Queue("agent", 5)}

    different: TaskApp[Any] = TaskApp()
    different.queue("shared", priority=2)
    with pytest.raises(TaskDefinitionError, match="priorities 1 and 2"):
        app.include(different)


async def test_child_waits_in_its_own_queue(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        parent = await tasks.start(tasks.tasks["repair"])
        await harness.claimed(queues=["urgent"])
        child = await harness.engine.start_child(WORKER, parent.id, 1, "a", "report", {})
        await tasks.start(tasks.tasks["check"])

        claimed = [(await harness.claimed(queues=["bulk", "default"])).task for _ in range(2)]

    assert child.queue == "bulk"
    assert claimed == ["check", "report"]
