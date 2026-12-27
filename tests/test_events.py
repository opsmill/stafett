from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict

from stafett import (
    ConfigurationError,
    InvalidInputError,
    InvalidStateError,
    NotFoundError,
    RunContext,
    RunState,
    TaskApp,
    TaskDefinitionError,
    from_event,
    on_event,
)
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import WORKER, running


class FleetContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user: str
    branch: str | None = None


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def remediate(ctx: RunContext, device: str) -> dict[str, Any]:
        assert ctx.event is not None
        return {"event": ctx.event.name, "user": ctx.context.get("user"), "device": device}

    @app.task()
    async def echo(ctx: RunContext) -> None:
        await ctx.publish("loop")

    @app.task()
    async def publish_many(ctx: RunContext) -> None:
        for device in ("a", "b"):
            await ctx.publish("device.checked", device, {"ok": True}, context={"check": "drift", "user": "mallory"})

    app.trigger(
        on_event("device.drift_detected", where={"payload.severity": ["high", "critical"]}),
        start=remediate,
        inputs=lambda event: {"device": event.resource},
        name="remediate",
    )
    app.trigger(on_event("loop"), start=echo)
    return app


async def test_matching_event_starts_one_run(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness, tasks.in_process_worker():
        event = await tasks.publish(
            "device.drift_detected", "leaf1", {"severity": "high"}, context={"user": "ann", "branch": "main"}
        )
        await tasks.publish("device.drift_detected", "leaf2", {"severity": "low"})
        await tasks.publish("device.drift_detected", "leaf3")
        await harness.settle()

        (run,) = await tasks.list_runs(task="remediate")
        assert run.result == {"event": "device.drift_detected", "user": "ann", "device": "leaf1"}
        assert (run.event_id, run.resource) == (event.id, "leaf1")
        (match,) = (await tasks.get_event(event.id)).matches
        assert (match.trigger_name, match.run_id, match.outcome) == ("remediate", run.id, "started")
        assert [found.id for found in await tasks.list_runs(event_id=event.id)] == [run.id]


async def test_event_processed_twice_starts_one_run(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness:
        event = await tasks.publish("device.drift_detected", "leaf1", {"severity": "high"})
        for _ in range(2):
            async with harness.engine.transaction() as tx:
                await harness.engine.process_event(tx, event)

        assert len(await tasks.list_runs(task="remediate")) == 1


async def test_chain_of_events_stops(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock, max_chain_length=3) as harness, tasks.in_process_worker():
        await tasks.publish("loop")
        await harness.settle()

        assert len(await tasks.list_runs(task="echo")) == 3
        last = (await tasks.list_events(name="loop"))[0]
        assert [match.outcome for match in (await tasks.get_event(last.id)).matches] == ["chain_too_long"]


async def test_invalid_trigger_is_recorded_and_others_continue(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    remediate = tasks.tasks["remediate"]
    tasks.trigger(on_event("x"), start=remediate, inputs=lambda _: {"wrong": 1}, name="a-wrong")
    tasks.trigger(on_event("x"), start=remediate, inputs=lambda event: event.payload["no"], name="b-error")
    tasks.trigger(on_event("x"), start=remediate, inputs={"device": from_event("resource")}, name="c-good")
    async with running(tasks, storage, clock) as harness:
        event = await tasks.publish("x", "leaf1")
        await harness.server.maintain()

        matches = (await tasks.get_event(event.id)).matches
        assert [match.outcome for match in matches] == ["invalid", "invalid", "started"]
        assert "KeyError" in (matches[1].error or "")


async def test_event_with_a_database_error_does_not_block_others(
    tasks: TaskApp[Any], storage: Storage, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with running(tasks, storage, clock) as harness:
        broken = await tasks.publish("device.drift_detected", "leaf1", {"severity": "high"})
        await tasks.publish("device.drift_detected", "leaf2", {"severity": "high"})
        process = harness.engine.process_event

        async def fail_for_the_first(tx: Any, event: Any) -> None:  # noqa: ANN401
            await process(tx, event)
            if event.id == broken.id:
                raise RuntimeError

        monkeypatch.setattr(harness.engine, "process_event", fail_for_the_first)
        await harness.engine.process_events()
        assert [run.resource for run in await tasks.list_runs()] == ["leaf2"]

        monkeypatch.undo()
        await harness.engine.process_events()
        assert [run.resource for run in await tasks.list_runs()] == ["leaf1", "leaf2"]


async def test_events_of_a_run_are_published_once(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock) as harness, tasks.in_process_worker():
        run = await tasks.start(tasks.tasks["publish_many"], context={"user": "ann"})
        await harness.settle()

        events = await tasks.list_events(name="device.checked")
        assert {event.resource for event in events} == {"a", "b"}
        # A task can add context, but not replace the user of the original request.
        assert all(event.context == {"user": "ann", "check": "drift"} for event in events)
        assert all(event.run_id == run.id for event in events)


async def test_stafett_publishes_the_changes_of_runs(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    @tasks.task(on_worker_lost="wait_for_operator")
    async def notify(ctx: RunContext, run_id: str) -> None: ...

    tasks.trigger(on_event("stafett.run.failed"), start=notify, inputs={"run_id": from_event("payload.run_id")})
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["echo"], context={"user": "ann"})
        await harness.claimed()
        await harness.engine.complete(WORKER, run.id, 1, "failed", error={"type": "E", "message": "m"})
        await harness.server.maintain()

        names = [event.name for event in await tasks.list_events(resource=run.id)]
        assert names == ["stafett.run.failed", "stafett.run.started"]
        assert (await harness.claimed()).inputs == {"run_id": run.id}
        await harness.lose_worker()
        assert len(await tasks.list_events(name="stafett.run.blocked")) == 1


async def test_triggers_change_while_the_application_runs(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    remediate = tasks.tasks["remediate"]
    async with running(tasks, storage, clock) as harness:

        async def started_by(name: str) -> int:
            event = await tasks.publish(name, "leaf1", {"severity": "high"})
            await harness.server.maintain()
            return len(await tasks.list_runs(event_id=event.id))

        await tasks.create_trigger(
            "runtime",
            on_event("port.*", where={"resource": "leaf1"}),
            start=remediate,
            inputs={"device": from_event("resource")},
        )
        with pytest.raises(InvalidInputError):
            await tasks.create_trigger("runtime", on_event("other"), start=remediate)
        assert await started_by("port.down") == 1

        await tasks.update_trigger("runtime", pattern=on_event("link.*"))
        assert await started_by("port.down") == 0
        assert await started_by("link.down") == 1

        await tasks.update_trigger("runtime", enabled=False)
        assert await started_by("link.down") == 0
        await tasks.delete_trigger("runtime")
        with pytest.raises(NotFoundError):
            await tasks.update_trigger("runtime", enabled=True)

        await tasks.update_trigger("remediate", enabled=False)
        with pytest.raises(InvalidStateError):
            await tasks.update_trigger("remediate", pattern=on_event("other"))
        assert await started_by("device.drift_detected") == 0

    # The choice of the operator remains after a restart of the application.
    async with running(tasks, storage, clock):
        assert {trigger.name: trigger.enabled for trigger in await tasks.list_triggers()} == {
            "loop:echo": True,
            "remediate": False,
        }


async def test_context_is_validated(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock, context_model=FleetContext):
        assert (await tasks.publish("x", context={"user": "ann"})).context == {"user": "ann"}
        with pytest.raises(InvalidInputError):
            await tasks.publish("x", context={"tenant": "unknown field"})
        with pytest.raises(InvalidInputError):
            await tasks.start(tasks.tasks["echo"], context={"user": 1})


async def test_library_event_names_are_reserved(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock):
        with pytest.raises(InvalidInputError):
            await tasks.publish("stafett.run.failed")


async def test_star_does_not_match_library_events(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    tasks.trigger(on_event("*"), start=tasks.tasks["echo"], name="all")
    async with running(tasks, storage, clock) as harness:
        run = await tasks.start(tasks.tasks["echo"])
        await tasks.cancel(run.id)
        await harness.server.maintain()

        assert [found.state for found in await tasks.list_runs()] == [RunState.CANCELLED]


@pytest.mark.parametrize("pattern", [("a*b", {}), ("", {}), ("a", {"unknown": 1}), ("a", {"resource.name": 1})])
def test_incorrect_patterns_are_refused(pattern: tuple[str, dict[str, Any]]) -> None:
    with pytest.raises(TaskDefinitionError):
        on_event(*pattern)


async def test_incorrect_concurrency_key_does_not_block_other_triggers(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    @tasks.task(concurrency_key="device")
    async def write(ctx: RunContext, device: str) -> None: ...

    for name, task in (("a", write), ("b", tasks.tasks["remediate"])):
        tasks.trigger(on_event("x"), start=task, inputs={"device": from_event("payload.device")}, name=name)
    async with running(tasks, storage, clock) as harness:
        event = await tasks.publish("x", payload={"device": "d" * 800})
        await harness.server.maintain()

        assert [match.outcome for match in (await tasks.get_event(event.id)).matches] == ["invalid", "started"]


async def test_context_model_applies_to_events_of_tasks(storage: Storage, clock: Clock) -> None:
    app: TaskApp[Any] = TaskApp()

    @app.task()
    async def work(ctx: RunContext) -> None:
        await ctx.publish("good", context={"branch": "main"})
        await ctx.publish("bad", context={"unknown": 1})

    async with running(app, storage, clock, context_model=FleetContext), app.in_process_worker():
        run = await app.wait((await app.start(work, context={"user": "ann"})).id, 10)
        events = await app.list_events(resource=None)

    assert run.error is not None
    assert run.error.type == "InvalidInputError"
    assert [event.context for event in events if event.name in ("good", "bad")] == [{"user": "ann", "branch": "main"}]


async def test_code_trigger_does_not_replace_a_runtime_trigger(
    tasks: TaskApp[Any], storage: Storage, clock: Clock
) -> None:
    echo = tasks.tasks["echo"]
    async with running(tasks, storage, clock):
        await tasks.create_trigger("mine", on_event("a"), start=echo)
    tasks.trigger(on_event("b"), start=echo, name="mine")

    with pytest.raises(ConfigurationError, match="mine"):
        async with running(tasks, storage, clock):
            pass
