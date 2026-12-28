"""A worker in a separate process, which connects through a real HTTP server."""

import asyncio
import os
import signal
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from sqlalchemy.ext.asyncio import create_async_engine
from starlette.applications import Starlette
from starlette.routing import Mount

from stafett import PermissionDeniedError, Run, RunState, Settings, TaskApp
from stafett._cli import main
from stafett.auth import WorkerTokens
from stafett.storage import SQLStorage

from .remote_tasks import change_device, echo, wait_for_file
from .remote_tasks import tasks as remote_tasks


@pytest.fixture
async def address(tmp_path: Path) -> AsyncGenerator[str]:
    """Address of an application with a real clock, short leases and no worker of its own."""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'app.db'}")
    storage = SQLStorage(engine)
    await storage.migrate()
    remote_tasks.configure(
        storage=storage,
        worker_auth=WorkerTokens(),
        settings=Settings(
            lease_seconds=2,
            confirm_seconds=1,
            report_interval_seconds=0.2,
            maintenance_interval_seconds=0.2,
            poll_interval_seconds=0.1,
        ),
    )

    @asynccontextmanager
    async def lifespan(_: Starlette) -> AsyncGenerator[None]:
        async with remote_tasks.running(worker=False):
            yield

    app = Starlette(routes=[Mount("/tasks", remote_tasks.asgi())], lifespan=lifespan)
    server = uvicorn.Server(uvicorn.Config(app, port=0, log_level="warning", timeout_graceful_shutdown=1))
    serving = asyncio.create_task(server.serve())
    async with asyncio.timeout(10):
        while not server.started:  # noqa: ASYNC110 - uvicorn has no event for this
            await asyncio.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}/tasks"
    server.should_exit = True
    await serving
    await engine.dispose()


@asynccontextmanager
async def _worker(address: str, token: str, *options: str) -> AsyncGenerator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        *(sys.executable, "-c", "import sys; from stafett._cli import main; sys.exit(main())"),
        *("worker", "tests.remote_tasks:tasks", "--server", address, "--queue", "agent", *options),
        env={**os.environ, "STAFETT_WORKER_TOKEN": token},
        cwd=Path(__file__).parent.parent,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.communicate()


async def _state(run: Run, state: RunState, tasks: TaskApp[Any] = remote_tasks) -> Run:
    async with asyncio.timeout(20):
        while (found := await tasks.get_run(run.id)).state is not state:  # noqa: ASYNC110 - it also waits for runs that are finished
            await asyncio.sleep(0.02)
    return found


async def test_remote_worker_executes_a_run(address: str) -> None:
    token = await remote_tasks.create_worker_token("agent", queues=["agent"])
    async with _worker(address, token) as process:
        run = await remote_tasks.wait((await remote_tasks.start(echo, "héllo")).id, 20)

        assert (run.result, run.progress.message) == ("héllo", "half")
        process.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(process.wait(), 10) == 0


async def test_killed_worker_is_replaced(address: str, tmp_path: Path) -> None:
    token = await remote_tasks.create_worker_token("agent", queues=["agent"])
    file = tmp_path / "ready"
    async with _worker(address, token) as process:
        repeated = await remote_tasks.start(wait_for_file, str(file))
        careful = await remote_tasks.start(change_device, str(file))
        await _state(repeated, RunState.RUNNING)
        await _state(careful, RunState.RUNNING)
        await asyncio.sleep(0.5)  # Both runs are confirmed: the interval between reports is 0.2 seconds.
        process.kill()
        await process.wait()

    await _state(careful, RunState.BLOCKED)
    file.touch()
    async with _worker(address, token):
        assert (await remote_tasks.wait(repeated.id, 20)).result == 2
        assert (await remote_tasks.get_run(careful.id)).state is RunState.BLOCKED


async def test_stopped_worker_returns_its_run_at_once(address: str, tmp_path: Path) -> None:
    token = await remote_tasks.create_worker_token("agent", queues=["agent"])
    async with _worker(address, token, "--grace", "0") as process:
        run = await remote_tasks.start(wait_for_file, str(tmp_path / "never"))
        await _state(run, RunState.RUNNING)
        await asyncio.sleep(0.5)
        process.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(process.wait(), 10) == 0

    assert (await remote_tasks.get_run(run.id)).state is RunState.PENDING
    assert [attempt.outcome for attempt in await remote_tasks.get_attempts(run.id)] == ["returned"]


async def test_wrong_token_stops_the_command(address: str) -> None:
    async with _worker(address, "wrong") as process:
        _, stderr = await asyncio.wait_for(process.communicate(), 20)

    assert process.returncode == 1
    assert b"credentials" in stderr.lower()


@pytest.mark.parametrize("app", ["tests.remote_tasks", "tests.remote_tasks:echo", "tests.unknown:tasks"])
def test_wrong_application_path(app: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("STAFETT_WORKER_TOKEN", "token")

    assert main(["worker", app, "--server", "http://localhost:1", "--queue", "agent"]) == 1
    assert capsys.readouterr().err.startswith("stafett: ")


async def test_embedded_worker_reads_the_token_for_each_request(address: str) -> None:
    value = await remote_tasks.create_worker_token("agent", queues=["agent"])
    reads: list[str] = []
    stop = asyncio.Event()

    def token() -> str:
        reads.append(value)
        return value

    working = asyncio.create_task(remote_tasks.work(address, token=token, queues=["agent"], stop=stop))
    assert (await remote_tasks.wait((await remote_tasks.start(echo, "one")).id, 20)).result == "one"
    stop.set()
    await asyncio.wait_for(working, 10)

    assert len(reads) >= 4  # Claim, confirmation, completion and stop.


async def test_embedded_worker_raises_when_the_token_is_refused(address: str) -> None:
    with pytest.raises(PermissionDeniedError):
        await asyncio.wait_for(remote_tasks.work(address, token="wrong", queues=["agent"]), 10)
