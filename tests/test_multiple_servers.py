"""Two servers with their own workers on one PostgreSQL database."""

import asyncio
import time
import uuid
from collections import Counter
from collections.abc import AsyncGenerator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from itertools import pairwise
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import create_async_engine

from stafett import RunContext, RunState, Settings, TaskApp, from_event, on_event
from stafett.delivery import DatabaseDelivery
from stafett.plugins import Delivery
from stafett.redis import RedisDelivery
from stafett.storage import SQLStorage

Servers = tuple[TaskApp[Any], TaskApp[Any], Counter[str]]


def _tasks(calls: Counter[str]) -> TaskApp[Any]:
    tasks: TaskApp[Any] = TaskApp()

    @tasks.task()
    async def part(ctx: RunContext, name: str) -> None:
        calls[name] += 1

    @tasks.task()
    async def work(ctx: RunContext, number: int) -> int:
        calls[f"work {number}"] += 1
        await asyncio.gather(*(ctx.run(part, f"{number}-{n}", key=str(n)) for n in range(2)))
        return number

    @tasks.task()
    async def react(ctx: RunContext, name: str) -> None:
        calls[f"react {name}"] += 1

    @tasks.task(concurrency_key="device")
    async def write(ctx: RunContext, device: str) -> None:
        calls[f"in {device}"] += 1
        calls["overlap"] += calls[f"in {device}"] - 1
        await asyncio.sleep(0.01)
        calls[f"in {device}"] -= 1

    tasks.trigger(on_event("thing"), start=react, inputs={"name": from_event("resource")})
    return tasks


@pytest.fixture(params=["database", "redis"])
def new_delivery(request: pytest.FixtureRequest) -> Callable[[], Delivery]:
    if request.param == "database":
        return DatabaseDelivery
    url, prefix = request.getfixturevalue("redis_url"), f"{uuid.uuid4().hex}:"
    return lambda: RedisDelivery(url, prefix)


@pytest.fixture
async def servers(postgres_url: str, new_delivery: Callable[[], Delivery]) -> AsyncGenerator[Servers]:
    schema, calls = f"test_{uuid.uuid4().hex}", Counter[str]()
    apps = []
    async with AsyncExitStack() as stack:
        for _ in range(2):
            engine = create_async_engine(postgres_url, pool_size=10)
            stack.push_async_callback(engine.dispose)
            storage = SQLStorage(engine, schema=schema)
            tasks = _tasks(calls)
            tasks.configure(
                storage=storage,
                delivery=new_delivery(),
                settings=Settings(server_processes=2, maintenance_interval_seconds=0.2, poll_interval_seconds=0.5),
            )
            apps.append(tasks)
            await storage.migrate()
        for tasks in apps:
            await stack.enter_async_context(tasks.running(slots=10))
        yield apps[0], apps[1], calls


async def test_two_servers_execute_200_runs_once(servers: Servers) -> None:
    first, second, calls = servers
    runs = []
    for number in range(200):
        tasks = (first, second)[number % 2]
        runs.append(await tasks.start(tasks.tasks["work"], number))

    async with asyncio.timeout(60):
        results = await asyncio.gather(*(first.wait(run.id) for run in runs))

    assert [run.result for run in results] == list(range(200))
    assert len(calls) == 600
    assert set(calls.values()) == {1}


async def test_events_and_schedules_start_one_run(servers: Servers) -> None:
    first, second, calls = servers
    schedule = await first.schedule(first.tasks["part"], "scheduled", every=timedelta(seconds=1))
    for number in range(20):
        await (first, second)[number % 2].publish("thing", str(number))
    async with asyncio.timeout(20):
        while calls["scheduled"] < 2 or sum(calls[f"react {n}"] for n in range(20)) < 20:  # noqa: ASYNC110 - two servers
            await asyncio.sleep(0.05)
    await second.delete_schedule(schedule.id)

    assert {calls[f"react {n}"] for n in range(20)} == {1}
    times = [run.created_at for run in await first.list_runs(schedule_id=schedule.id)]
    assert all(later - earlier > timedelta(seconds=0.5) for later, earlier in pairwise(times))


async def test_concurrency_key_holds_across_servers(servers: Servers) -> None:
    first, second, calls = servers
    runs = [await tasks.start(tasks.tasks["write"], f"d{n % 3}") for n in range(15) for tasks in (first, second)]

    async with asyncio.timeout(30):
        finished = await asyncio.gather(*(second.wait(run.id) for run in runs))

    assert {run.state for run in finished} == {RunState.SUCCEEDED}
    assert calls["overlap"] == 0


async def test_runs_start_after_redis_lost_its_data(postgres_url: str, redis_url: str) -> None:
    calls = Counter[str]()
    tasks = _tasks(calls)
    prefix = f"{uuid.uuid4().hex}:"
    engine = create_async_engine(postgres_url)
    storage = SQLStorage(engine, schema=f"test_{uuid.uuid4().hex}")
    await storage.migrate()
    tasks.configure(storage=storage, delivery=RedisDelivery(redis_url, prefix))
    async with tasks.running(worker=False):
        run = await tasks.start(tasks.tasks["part"], "a")
        async with Redis.from_url(redis_url) as client:
            keys = await client.keys(f"{prefix}*")
            assert len(keys) == 1
            await client.delete(*keys)

    # The application restarts with another delivery method. The open run remains in the database.
    tasks.configure(storage=storage, delivery=DatabaseDelivery())
    async with tasks.running():
        started = time.monotonic()
        assert (await tasks.wait(run.id, 10)).state is RunState.SUCCEEDED
        assert time.monotonic() - started < 5
    await engine.dispose()
