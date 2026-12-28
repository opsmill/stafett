import asyncio
import json
from collections.abc import AsyncGenerator
from typing import Any

import httpx
import pytest
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response
from starlette.types import ASGIApp, Message

from stafett import InvalidInputError, NotFoundError, RunContext, RunState, TaskApp
from stafett.auth import WorkerTokens
from stafett.plugins import Storage
from stafett.testing import Clock

from .helpers import Harness, running


@pytest.fixture
def tasks() -> TaskApp[Any]:
    app: TaskApp[Any] = TaskApp()

    @app.task(queue="agent")
    async def collect(ctx: RunContext) -> int:
        return 1

    @app.task(queue="agent")
    async def reboot(ctx: RunContext) -> None: ...

    @app.task()
    async def delete_everything(ctx: RunContext) -> None: ...

    return app


@pytest.fixture
async def harness(tasks: TaskApp[Any], storage: Storage, clock: Clock) -> AsyncGenerator[Harness]:
    async with running(tasks, storage, clock, worker_auth=WorkerTokens()) as harness:
        yield harness


class Client:
    """Sends requests to the worker API with one token."""

    def __init__(self, tasks: TaskApp[Any], token: str | None, version: str = "1") -> None:
        headers = {"Stafett-Protocol": version} | ({"Authorization": f"Bearer {token}"} if token else {})
        self.http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=tasks.asgi()), base_url="http://test/worker/v1", headers=headers
        )

    async def post(self, path: str, **body: Any) -> tuple[int, Any]:  # noqa: ANN401
        response = await self.http.post(path, json=body)
        return response.status_code, response.json() if response.content else None

    async def claim(self, queue: str = "agent", worker_id: str = "w1", **options: Any) -> tuple[int, Any]:  # noqa: ANN401
        body = {"name": "w", "tasks": ["collect", "reboot", "delete_everything"], "slots": 1}
        return await self.post("/claim", worker_id=worker_id, queues=[queue], **{**body, **options})


async def test_worker_executes_a_run_through_the_api(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"]))
    assert await client.claim() == (204, None)
    run = await tasks.start(tasks.tasks["collect"])
    path = f"/runs/{run.id}"

    status, assignment = await client.claim()
    assert (status, assignment["run"]["id"]) == (200, run.id)
    log = {"time": "2027-01-01T00:00:00Z", "level": "warning", "message": "slow"}
    assert await client.post(f"{path}/report", attempt=1, progress={"percent": 50}, logs=[log]) == (
        200,
        {"cancel_requested": False},
    )
    assert (await tasks.get_run(run.id)).progress.percent == 50
    assert [line.message for line in await tasks.get_logs(run.id)] == ["slow"]
    assert (await client.post(f"{path}/complete", attempt=1, outcome="succeeded", result=5))[0] == 200
    assert (await tasks.get_run(run.id)).result == 5

    (worker,) = await tasks.list_workers()
    assert (worker.identity, worker.connected) == ("agent", True)
    await client.post("/stop", worker_id="w1")
    assert not (await tasks.list_workers())[0].connected


async def test_wrong_credentials_are_refused(harness: Harness, tasks: TaskApp[Any]) -> None:
    token = await tasks.create_worker_token("agent", queues=["agent"])
    other = await tasks.create_worker_token("other", queues=["agent"])
    await tasks.revoke_worker_token("agent")

    assert (await Client(tasks, None).claim())[0] == 401
    assert (await Client(tasks, "wrong").claim())[0] == 401
    assert (await Client(tasks, token).claim())[0] == 401
    assert (await Client(tasks, other).claim())[0] == 204
    assert (await Client(tasks, other).claim("default"))[0] == 403
    with pytest.raises(NotFoundError):
        await tasks.revoke_worker_token("agent")


async def test_revoked_token_can_be_replaced(harness: Harness, tasks: TaskApp[Any]) -> None:
    old = await tasks.create_worker_token("agent", queues=["agent"])
    with pytest.raises(InvalidInputError):
        await tasks.create_worker_token("agent", queues=["agent"])
    await tasks.revoke_worker_token("agent")
    new = await tasks.create_worker_token("agent", queues=["agent"])

    assert (await Client(tasks, old).claim())[0] == 401
    assert (await Client(tasks, new).claim())[0] == 204


async def test_token_is_not_stored(harness: Harness, tasks: TaskApp[Any], storage: Storage) -> None:
    token = await tasks.create_worker_token("agent", queues=["agent"])

    async with storage.read() as connection:
        (row,) = await connection.execute(storage.tables.worker_tokens.select())
    assert token not in str(row)


async def test_incompatible_version_is_refused(harness: Harness, tasks: TaskApp[Any]) -> None:
    token = await tasks.create_worker_token("agent", queues=["agent"])

    status, body = await Client(tasks, token, version="2").claim()

    assert status == 426
    assert "version 2" in body["error"]["message"]
    assert "supports 1" in body["error"]["message"]


async def test_token_limits_the_tasks(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"], tasks=["collect"]))
    await tasks.start(tasks.tasks["reboot"])

    assert (await client.claim())[0] == 204


async def test_token_limits_children_and_events(harness: Harness, tasks: TaskApp[Any]) -> None:
    limited = Client(tasks, await tasks.create_worker_token("limited", queues=["agent"]))
    allowed = Client(
        tasks,
        await tasks.create_worker_token(
            "allowed", queues=["agent"], start_tasks=["delete_everything"], events=["backup.*"]
        ),
    )
    for client, expected in ((limited, 403), (allowed, 200)):
        run = await tasks.start(tasks.tasks["collect"])
        assert (await client.claim(worker_id=str(expected)))[0] == 200
        path = f"/runs/{run.id}"

        children = await client.post(f"{path}/children", attempt=1, key="a", task="delete_everything", inputs={})
        own = await client.post(f"{path}/children", attempt=1, key="b", task="reboot", inputs={})
        event = await client.post(f"{path}/events", attempt=1, key="a", name="backup.completed")
        other = await client.post(f"{path}/events", attempt=1, key="b", name="device.drift_detected")

        assert (children[0], own[0], event[0], other[0]) == (expected, 200, expected, 403)
        await tasks.cancel(run.id)


async def test_library_event_cannot_be_forged(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"], events=["*"]))
    run = await tasks.start(tasks.tasks["collect"])
    await client.claim()

    status, _ = await client.post(f"/runs/{run.id}/events", attempt=1, key="a", name="stafett.run.failed")

    assert status == 422


async def test_worker_cannot_use_the_runs_of_another_identity(harness: Harness, tasks: TaskApp[Any]) -> None:
    first = Client(tasks, await tasks.create_worker_token("first", queues=["agent"]))
    second = Client(tasks, await tasks.create_worker_token("second", queues=["agent"]))
    run = await tasks.start(tasks.tasks["collect"])
    await first.claim()

    assert (await second.claim(worker_id="w1"))[0] == 403
    for action, body in (("report", {}), ("complete", {"outcome": "succeeded"}), ("children/x/wait", {})):
        status, answer = await second.post(f"/runs/{run.id}/{action}", attempt=1, **body)
        assert (status, answer["error"]["code"]) == (409, "lease_lost")

    # A child of another run is not readable, even with a valid lease.
    own = await tasks.start(tasks.tasks["collect"])
    assert (await second.claim(worker_id="w2"))[1]["run"]["id"] == own.id
    assert (await second.post(f"/runs/{own.id}/children/{run.id}/wait", attempt=1))[0] == 404


async def test_invalid_requests_are_refused(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"]))

    assert (await client.claim(slots=0))[0] == 422
    assert (await client.claim(wait=3600))[0] == 422
    assert (await client.http.post("/claim", content=b"{")).status_code == 422
    assert (await client.http.post("/claim", content=b"x" * 9_000_000)).status_code == 413


async def test_requests_are_refused_before_the_start(tasks: TaskApp[Any]) -> None:
    status, body = await Client(tasks, "token").claim()

    assert (status, body["error"]["code"]) == (503, "not_running")


async def test_report_tells_the_worker_to_cancel(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"]))
    run = await tasks.start(tasks.tasks["collect"])
    await client.claim()
    path = f"/runs/{run.id}"
    await client.post(f"{path}/report", attempt=1)
    await tasks.cancel(run.id)

    assert (await client.post(f"{path}/report", attempt=1))[1] == {"cancel_requested": True}
    assert (await client.post(f"{path}/children", attempt=1, key="a", task="reboot", inputs={}))[1]["error"][
        "code"
    ] == "cancelled"
    await client.post(f"{path}/complete", attempt=1, outcome="cancelled")
    assert (await tasks.get_run(run.id)).state is RunState.CANCELLED


async def _claim_until_disconnected(app: ASGIApp, token: str) -> None:
    """Send a claim that waits for 20 seconds, and close the connection after a short time."""
    body = {"worker_id": "w1", "name": "w", "queues": ["agent"], "tasks": ["collect"], "slots": 1, "wait": 20}
    messages: list[Message] = [{"type": "http.request", "body": json.dumps(body).encode(), "more_body": False}]

    async def receive() -> Message:
        if messages:
            return messages.pop()
        await asyncio.sleep(0.1)
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None: ...

    headers = [(b"authorization", f"Bearer {token}".encode()), (b"stafett-protocol", b"1")]
    scope = {"type": "http", "method": "POST", "path": "/worker/v1/claim", "query_string": b"", "headers": headers}
    await app(scope, receive, send)


@pytest.mark.parametrize("middleware", [False, True])
async def test_request_of_a_disconnected_worker_ends(harness: Harness, tasks: TaskApp[Any], middleware: bool) -> None:
    async def pass_on(request: Request, call_next: RequestResponseEndpoint) -> Response:
        return await call_next(request)

    token = await tasks.create_worker_token("agent", queues=["agent"])
    app = BaseHTTPMiddleware(tasks.asgi(), dispatch=pass_on) if middleware else tasks.asgi()

    async with asyncio.timeout(5):
        await _claim_until_disconnected(app, token)

    run = await tasks.start(tasks.tasks["collect"])
    await asyncio.sleep(0.1)
    assert (await tasks.get_run(run.id)).state is RunState.PENDING


async def test_stop_ends_the_request_of_a_remote_worker(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"]))
    waiting = asyncio.create_task(client.claim(wait=20))
    async with asyncio.timeout(5):
        while not await tasks.list_workers():  # noqa: ASYNC110 - the claim registers the worker
            await asyncio.sleep(0.01)
        await client.post("/stop", worker_id="w1")

        assert await waiting == (204, None)


async def test_incorrect_error_of_a_worker_is_refused(harness: Harness, tasks: TaskApp[Any]) -> None:
    client = Client(tasks, await tasks.create_worker_token("agent", queues=["agent"]))
    run = await tasks.start(tasks.tasks["collect"])
    await client.claim()

    for error in ({}, {"type": 1, "message": "m"}, {"type": "E", "message": "m" * 10_001}):
        status, _ = await client.post(f"/runs/{run.id}/complete", attempt=1, outcome="failed", error=error)
        assert status == 422
    assert (await tasks.list_runs())[0].state is RunState.RUNNING


async def test_name_of_the_in_process_worker_is_reserved(harness: Harness, tasks: TaskApp[Any]) -> None:
    with pytest.raises(InvalidInputError):
        await tasks.create_worker_token("in-process", queues=["agent"])
