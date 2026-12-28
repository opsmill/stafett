import asyncio
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from zoneinfo import ZoneInfo

import pytest
from pydantic import AfterValidator

from stafett import InvalidInputError, InvalidStateError, RunContext, RunState, TaskApp
from stafett._models import MissedRule
from stafett._rules import Recurrence
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import Harness, running

HOUR = timedelta(hours=1)


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def check(ctx: RunContext, site: str) -> None: ...

    return app


async def _count(harness: Harness, tasks: TaskApp[Any]) -> int:
    await harness.server.maintain()
    return len(await tasks.list_runs())


async def test_one_time_schedule_starts_once(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        schedule = await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR, context={"user": "ann"})
        assert await _count(harness, tasks) == 0

        clock.advance(HOUR)
        assert await _count(harness, tasks) == 1
        clock.advance(HOUR)
        assert await _count(harness, tasks) == 1

        (run,) = await tasks.list_runs(schedule_id=schedule.id)
        assert (run.inputs, run.context) == ({"site": "paris"}, {"user": "ann"})
        (finished,) = await tasks.list_schedules()
        assert (finished.enabled, finished.next_at, finished.last_outcome) == (False, None, "started")


@pytest.mark.parametrize(("on_missed", "runs", "outcome"), [("skip", 0, "missed"), ("run_once", 1, "started")])
async def test_rule_for_missed_times(
    tasks: TaskApp[Any],
    storage: Storage,
    clock: Clock,
    on_missed: MissedRule,
    runs: int,
    outcome: str,
) -> None:
    async with running(tasks, storage, clock):
        await tasks.schedule(tasks.tasks["check"], "paris", every=HOUR, on_missed=on_missed)
    clock.advance(5 * HOUR + timedelta(minutes=30))

    async with running(tasks, storage, clock) as harness:
        assert await _count(harness, tasks) == runs
        (schedule,) = await tasks.list_schedules()
        assert schedule.last_outcome == outcome
        assert schedule.next_at == clock() + timedelta(minutes=30)
        assert len(await tasks.list_events(name="stafett.schedule.missed")) == 1 - runs


async def test_short_restart_does_not_miss_a_time(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR)
        clock.advance(HOUR + timedelta(seconds=30))

        assert await _count(harness, tasks) == 1


async def test_declaration_at_each_start_keeps_the_schedule(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    check = tasks.tasks["check"]
    async with running(tasks, storage, clock) as harness:
        first = await tasks.schedule(check, "paris", every=HOUR, key="hourly")
        clock.advance(timedelta(minutes=50))
        second = await tasks.schedule(check, "rome", every=HOUR, key="hourly")

        assert (second.id, second.next_at, second.inputs) == (first.id, first.next_at, {"site": "rome"})

        await tasks.update_schedule(first.id, enabled=False)
        assert not (await tasks.schedule(check, "rome", every=HOUR, key="hourly")).enabled
        clock.advance(HOUR)
        assert await _count(harness, tasks) == 0

        changed = await tasks.schedule(check, "rome", every=2 * HOUR, key="hourly")
        assert (changed.enabled, changed.next_at) == (True, clock() + 2 * HOUR)

        once = await tasks.schedule(check, "rome", at=clock() + HOUR, key="once")
        clock.advance(HOUR)
        assert await _count(harness, tasks) == 1
        again = await tasks.schedule(check, "rome", at=once.at, key="once")
        assert not again.enabled
        assert await _count(harness, tasks) == 1


async def test_pause_and_resume(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        schedule = await tasks.schedule(tasks.tasks["check"], "paris", every=HOUR, on_missed="run_once")
        await tasks.update_schedule(schedule.id, enabled=False)
        clock.advance(3 * HOUR + timedelta(minutes=1))
        assert await _count(harness, tasks) == 0

        resumed = await tasks.update_schedule(schedule.id, enabled=True)
        assert resumed.next_at == clock() + timedelta(minutes=59)
        assert await _count(harness, tasks) == 0
        clock.advance(HOUR)
        assert await _count(harness, tasks) == 1

        moved = await tasks.update_schedule(schedule.id, cron="0 2 * * 6", timezone="Europe/Paris")
        assert (moved.every_seconds, moved.cron) == (None, "0 2 * * 6")
        await tasks.delete_schedule(schedule.id)
        assert await tasks.list_schedules() == []


async def test_one_time_schedule_cannot_resume_after_its_time(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock):
        schedule = await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR)
        await tasks.update_schedule(schedule.id, enabled=False)
        clock.advance(2 * HOUR)

        with pytest.raises(InvalidStateError):
            await tasks.update_schedule(schedule.id, enabled=True)
        assert (await tasks.update_schedule(schedule.id, at=clock() + HOUR, enabled=True)).enabled


async def test_change_window_does_not_start_late(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR, start_within=timedelta(minutes=15))
        clock.advance(HOUR)
        await harness.server.maintain()
        clock.advance(timedelta(minutes=16))
        await harness.server.maintain()

        (run,) = await tasks.list_runs()
        assert (run.state, run.failure_reason) == (RunState.FAILED, "not_started")


async def test_parallel_checks_start_one_run(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        await tasks.schedule(tasks.tasks["check"], "paris", every=HOUR)
        clock.advance(HOUR)

        await asyncio.gather(*(harness.engine.start_due_schedules() for _ in range(5)))

        assert len(await tasks.list_runs()) == 1


async def test_schedule_of_a_removed_task_does_not_stop_others(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    @tasks.task()
    async def old(ctx: RunContext) -> None: ...

    async with running(tasks, storage, clock) as harness:
        await tasks.schedule(old, every=HOUR)
        await tasks.schedule(tasks.tasks["check"], "paris", every=HOUR)
        del tasks.tasks["old"]
        clock.advance(HOUR)

        assert await _count(harness, tasks) == 1
        assert {schedule.last_outcome for schedule in await tasks.list_schedules()} == {"invalid", "started"}


def test_cron_keeps_the_local_time_when_the_offset_changes() -> None:
    paris = ZoneInfo("Europe/Paris")
    recurrence = Recurrence(cron="0 2 * * 6", timezone="Europe/Paris")
    time = datetime(2027, 3, 20, 12, tzinfo=paris).astimezone(UTC)
    found = []
    for _ in range(2):
        time = recurrence.after(time, time) or time
        found.append(time)

    assert [moment.astimezone(paris).hour for moment in found] == [2, 2]
    assert [moment.hour for moment in found] == [1, 0]


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"every": HOUR, "cron": "* * * * *"},
        {"every": timedelta(milliseconds=1)},
        {"cron": "every hour"},
        {"cron": "0 0 30 2 *"},
        {"cron": "* * * * *", "timezone": "Europe/Atlantis"},
        {"at": datetime(2027, 1, 1)},
    ],
)
def test_incorrect_times_are_refused(options: dict[str, Any]) -> None:
    with pytest.raises(InvalidInputError):
        Recurrence(**options)


async def test_error_of_one_schedule_does_not_stop_others(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with running(tasks, storage, clock) as harness:
        broken = await tasks.schedule(tasks.tasks["check"], "broken", every=HOUR)
        await tasks.schedule(tasks.tasks["check"], "paris", every=HOUR + timedelta(seconds=1))
        clock.advance(HOUR + timedelta(seconds=1))
        start = harness.engine._start_schedule

        async def fail_for_the_first(tx: Any, row: Any) -> None:  # noqa: ANN401
            await start(tx, row)
            if row["id"] == broken.id:
                raise RuntimeError

        with monkeypatch.context() as patch:
            patch.setattr(harness.engine, "_start_schedule", fail_for_the_first)
            await harness.engine.start_due_schedules()
        assert [run.inputs["site"] for run in await tasks.list_runs()] == ["paris"]

        assert await _count(harness, tasks) == 2


async def test_error_in_a_validator_is_recorded(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    known = {"paris"}

    def check(value: str) -> str:
        return {name: name for name in known}[value]

    @tasks.task()
    async def strict(ctx: RunContext, site: Annotated[str, AfterValidator(check)]) -> None: ...

    async with running(tasks, storage, clock) as harness:
        await tasks.schedule(strict, "paris", every=HOUR)
        known.clear()
        clock.advance(HOUR)

        assert await _count(harness, tasks) == 0
        assert (await tasks.list_schedules())[0].last_outcome == "invalid"


async def test_finished_schedule_starts_again_with_a_new_time(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    async with running(tasks, storage, clock) as harness:
        schedule = await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR)
        clock.advance(HOUR)
        assert await _count(harness, tasks) == 1

        assert (await tasks.update_schedule(schedule.id, at=clock() + HOUR)).enabled
        clock.advance(HOUR)
        assert await _count(harness, tasks) == 2


async def test_old_finished_schedules_are_deleted(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR)
        await tasks.schedule(tasks.tasks["check"], "paris", at=clock() + HOUR, key="kept")
        clock.advance(HOUR)
        await harness.server.maintain()
        clock.advance(timedelta(days=31))
        await harness.engine.delete_old_records()

        assert [schedule.key for schedule in await tasks.list_schedules()] == ["kept"]
