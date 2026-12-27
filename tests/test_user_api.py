import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import aclosing
from datetime import timedelta
from typing import Any

import httpx
import pytest

from stafett import AccessRequest, RunContext, RunState, RunUpdate, TaskApp
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import WORKER, Harness, running


async def _authorize(access: AccessRequest) -> bool:
    user = access.request.headers.get("x-user")
    if user == "admin":
        return True
    if access.action == "start":
        return access.task == "work"
    return access.run is not None and access.run.context.get("user") == user


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task(on_worker_lost="wait_for_operator")
    async def work(ctx: RunContext, steps: int = 3) -> str:
        for step in range(1, steps + 1):
            ctx.progress(100 * step / steps, f"step {step}", step="copy", data={"step": step})
            ctx.log(f"finished {step}")
            await asyncio.sleep(0)
        return "done"

    @app.task()
    async def endless(ctx: RunContext) -> None:
        await asyncio.Event().wait()

    @app.task()
    async def secret(ctx: RunContext) -> None: ...

    return app


@pytest.fixture
async def harness(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> AsyncGenerator[Harness]:
    async with running(tasks, storage, clock, authorize=_authorize) as harness:
        yield harness


def _client(tasks: TaskApp[Any], user: str = "admin") -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=tasks.asgi()),
        base_url="http://test/api/v1",
        headers={"x-user": user, "content-type": "application/json"},
    )


async def test_follow_yields_progress_logs_and_the_final_state(harness: Harness, tasks: TaskApp[Any]) -> None:
    run = await tasks.start(tasks.tasks["work"])
    updates: list[RunUpdate] = []
    async with tasks.in_process_worker(), asyncio.timeout(10), aclosing(tasks.follow(run.id)) as stream:
        async for update in stream:
            updates.append(update)

    last = updates[-1].run
    assert (updates[0].run.state, last.state, last.result) == (RunState.PENDING, RunState.SUCCEEDED, "done")
    assert (last.progress.percent, last.progress.step, last.progress.data) == (100, "copy", {"step": 3})
    messages = [log.message for update in updates for log in update.logs]
    assert messages == ["finished 1", "finished 2", "finished 3"]


async def test_follow_reports_children(harness: Harness, tasks: TaskApp[Any]) -> None:
    run = await tasks.start(tasks.tasks["work"])
    await harness.claimed()
    async with asyncio.timeout(10), aclosing(tasks.follow(run.id)) as updates:
        assert (await anext(updates)).children == []
        child = await harness.engine.start_child(WORKER, run.id, 1, "a", "secret", {})
        async for update in updates:
            if update.children:
                assert [found.id for found in update.children] == [child.id]
                break


async def test_event_stream(harness: Harness, tasks: TaskApp[Any]) -> None:
    async with _client(tasks) as client, tasks.in_process_worker():
        run = (await client.post("/runs", json={"task": "work", "inputs": {"steps": 1}})).json()
        response = await client.get(f"/runs/{run['id']}/follow")

    assert response.headers["content-type"].startswith("text/event-stream")
    blocks = response.text.strip().split("\n\n")
    assert blocks[-1].startswith("event: end")
    assert json.loads(blocks[-2].split("data: ")[1])["run"]["state"] == "succeeded"


async def test_user_cancels_an_executing_run(harness: Harness, tasks: TaskApp[Any]) -> None:
    run = await tasks.start(tasks.tasks["endless"], context={"user": "ann"})
    async with tasks.in_process_worker(), _client(tasks, "ann") as client:
        await harness.until(run.id, lambda run: run.state is RunState.RUNNING and run.started_at is not None)

        assert (await client.post(f"/runs/{run.id}/cancel")).json()["cancel_requested"]
        assert (await tasks.wait(run.id, 10)).state is RunState.CANCELLED


async def test_permissions_of_the_application_apply(harness: Harness, tasks: TaskApp[Any]) -> None:
    run = await tasks.start(tasks.tasks["work"], context={"user": "ann"})
    async with _client(tasks, "ann") as ann, _client(tasks, "bob") as bob, _client(tasks) as admin:
        for path in ("", "/tree", "/logs", "/attempts", "/follow"):
            assert (await bob.get(f"/runs/{run.id}{path}")).status_code == 403
        for path in ("cancel", "resolve"):
            assert (await bob.post(f"/runs/{run.id}/{path}", json={"outcome": "failed"})).status_code == 403
        for path in ("/events", "/schedules", "/triggers", "/workers", "/queues"):
            assert (await bob.get(path)).status_code == 403
            assert (await admin.get(path)).status_code == 200

        assert (await ann.get(f"/runs/{run.id}/tree")).json()["run"]["id"] == run.id
        assert (await bob.get("/runs")).json() == []
        assert [found["id"] for found in (await ann.get("/runs")).json()] == [run.id]
        assert (await ann.post("/runs", json={"task": "secret"})).status_code == 403
        assert (await admin.get("/runs/unknown")).status_code == 404


async def test_known_key_does_not_reveal_the_run_of_another_user(harness: Harness, tasks: TaskApp[Any]) -> None:
    await tasks.start(tasks.tasks["work"], context={"user": "ann"}, key="k")

    async with _client(tasks, "bob") as bob:
        assert (await bob.post("/runs", json={"task": "work", "key": "k"})).status_code == 403


async def test_api_is_closed_without_a_permission_function(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> None:
    async with running(tasks, storage, clock), _client(tasks) as client:
        run = await tasks.start(tasks.tasks["work"])

        assert (await client.get("/runs")).status_code == 403
        assert (await client.get(f"/runs/{run.id}")).status_code == 403
        assert (await client.get("/runs/unknown")).status_code == 403
        assert (await client.post("/runs", json={"task": "work"})).status_code == 403


async def test_form_of_another_website_is_refused(harness: Harness, tasks: TaskApp[Any]) -> None:
    run = await tasks.start(tasks.tasks["work"])
    async with _client(tasks) as client:
        response = await client.post(f"/runs/{run.id}/cancel", headers={"content-type": "text/plain"})

    assert response.status_code == 415


async def test_filters(harness: Harness, tasks: TaskApp[Any], clock: Clock) -> None:
    work, secret = tasks.tasks["work"], tasks.tasks["secret"]
    first = await tasks.start(work, context={"user": "ann", "branch": "main", "build": 5}, resource="leaf1")
    clock.advance(timedelta(hours=1))
    second = await tasks.start(secret, context={"user": "bob"}, resource="leaf2")
    await tasks.cancel(second.id)

    async with _client(tasks) as client:

        async def find(**params: str) -> list[str]:
            response = await client.get("/runs", params=params)
            assert response.status_code == 200, response.text
            return [run["id"] for run in response.json()]

        assert await find() == [second.id, first.id]
        assert await find(task="work") == [first.id]
        assert await find(state="cancelled") == [second.id]
        assert await find(resource="leaf1") == [first.id]
        assert await find(**{"context.user": "ann", "context.branch": "main"}) == [first.id]
        assert await find(**{"context.build": "5"}) == [first.id]
        assert await find(**{"context.user": "bob", "task": "work"}) == []
        assert await find(created_after=second.created_at.isoformat()) == [second.id]
        assert await find(created_before=second.created_at.isoformat()) == [first.id]
        assert await find(limit="1") == [second.id]
        assert await find(before=second.id) == [first.id]
        for wrong in ({"state": "unknown"}, {"limit": "0"}, {"created_after": "2027-01-01T00:00:00"}):
            assert (await client.get("/runs", params=wrong)).status_code == 422


async def test_page_contains_only_visible_runs(harness: Harness, tasks: TaskApp[Any]) -> None:
    mine = await tasks.start(tasks.tasks["work"], context={"user": "ann"})
    for _ in range(5):
        await tasks.start(tasks.tasks["work"], context={"user": "bob"})

    async with _client(tasks, "ann") as ann:
        assert [run["id"] for run in (await ann.get("/runs", params={"limit": 2})).json()] == [mine.id]


async def test_operator_uses_the_api(harness: Harness, tasks: TaskApp[Any]) -> None:
    run = await tasks.start(tasks.tasks["work"])
    await harness.claimed()
    await harness.lose_worker()
    schedule = await tasks.schedule(tasks.tasks["work"], every=timedelta(hours=1))
    async with _client(tasks) as client:
        blocked = await client.get("/queues")
        assert blocked.json()[0]["blocked"] == 1
        resolved = await client.post(f"/runs/{run.id}/resolve", json={"outcome": "succeeded", "result": "by hand"})
        assert resolved.json()["result"] == "by hand"
        assert (await client.post(f"/runs/{run.id}/resolve", json={"outcome": "retry"})).status_code == 409
        assert (await client.get(f"/runs/{run.id}/attempts")).json()[0]["outcome"] == "lost"

        paused = await client.patch(f"/schedules/{schedule.id}", json={"enabled": False})
        assert paused.json()["enabled"] is False
        assert (await client.delete(f"/schedules/{schedule.id}")).status_code == 204
        event = (await client.get("/events", params={"name": "stafett.run.blocked"})).json()[0]
        assert (await client.get(f"/events/{event['id']}")).json()["matches"] == []


async def test_search_for_visible_runs_is_limited(
    harness: Harness, tasks: TaskApp[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("stafett._http._MAX_SCANNED_RUNS", 100)
    mine = await tasks.start(tasks.tasks["work"], context={"user": "ann"})
    for _ in range(120):
        await tasks.start(tasks.tasks["work"], context={"user": "bob"})

    async with _client(tasks, "ann") as ann:
        first = await ann.get("/runs", params={"limit": 1})
        assert first.json() == []
        second = await ann.get("/runs", params={"limit": 1, "before": first.headers["stafett-next"]})

    assert [run["id"] for run in second.json()] == [mine.id]
    assert "stafett-next" not in second.headers


async def test_reconnected_stream_does_not_repeat_logs(harness: Harness, tasks: TaskApp[Any]) -> None:
    async with _client(tasks) as client, tasks.in_process_worker():
        run = await tasks.wait((await tasks.start(tasks.tasks["work"])).id, 10)
        first = await client.get(f"/runs/{run.id}/follow")
        last = first.text.split("\n", 1)[0].removeprefix("id: ")
        second = await client.get(f"/runs/{run.id}/follow", headers={"last-event-id": last})

    assert "finished 3" in first.text
    assert "finished 3" not in second.text


async def test_filter_on_a_boolean(harness: Harness, tasks: TaskApp[Any]) -> None:
    runs = [await tasks.start(tasks.tasks["work"], context={"urgent": value}) for value in (True, False)]

    for run, value in zip(runs, ("true", "false"), strict=True):
        assert [found.id for found in await tasks.list_runs(context={"urgent": value})] == [run.id]
