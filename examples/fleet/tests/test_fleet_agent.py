"""A test with the real processes: the web server of the application, and agents that connect to it."""

import asyncio
import os
import signal
import socket
import sys
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest

EXAMPLE = Path(__file__).parent.parent


class Processes:
    """Starts the programs of the example with their own data directory."""

    def __init__(self, data: Path) -> None:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.address = f"http://127.0.0.1:{listener.getsockname()[1]}"
        self.environment = {
            **os.environ,
            "FLEET_DATA": str(data),
            "FLEET_STEP_SECONDS": "0.2",
            "FLEET_LEASE_SECONDS": "2",
        }

    @asynccontextmanager
    async def run(self, *arguments: str, **environment: str) -> AsyncGenerator[asyncio.subprocess.Process]:
        """Run a Python module until the end of the block."""
        process = await asyncio.create_subprocess_exec(
            *(sys.executable, *arguments), cwd=EXAMPLE, env={**self.environment, **environment}, stdout=-1
        )
        try:
            yield process
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGINT)
            await asyncio.wait_for(process.communicate(), 20)

    def server(self) -> Any:  # noqa: ANN401
        """Run the application."""
        port = self.address.rpartition(":")[2]
        return self.run("-m", "uvicorn", "fleet.app:app", "--port", port, "--log-level", "warning")

    def agent(self, token: str) -> Any:  # noqa: ANN401
        """Run an agent, which receives only an address and a token."""
        command = "from stafett._cli import main; raise SystemExit(main())"
        address = f"{self.address}/tasks"
        return self.run(
            *("-c", command, "worker", "fleet.agent:agent_tasks", "--server", address, "--queue", "cluster"),
            STAFETT_WORKER_TOKEN=token,
        )


@pytest.fixture
def processes(tmp_path: Path) -> Processes:
    return Processes(tmp_path)


async def _until(client: httpx.AsyncClient, path: str, condition: Callable[[Any], bool]) -> Any:  # noqa: ANN401
    async with asyncio.timeout(20):
        while True:
            try:
                response = await client.get(path)
                if response.status_code == 200 and condition(response.json()):
                    return response.json()
            except httpx.ConnectError:
                pass
            await asyncio.sleep(0.05)


async def test_agent_that_is_killed_does_not_cause_a_second_backup(processes: Processes, tmp_path: Path) -> None:
    async with processes.run("-m", "fleet.issue_token") as issuing:
        output, _ = await asyncio.wait_for(issuing.communicate(), 20)
        token = output.decode().strip()

    cookies, headers = {"user": "ada"}, {"content-type": "application/json"}
    async with (
        processes.server(),
        httpx.AsyncClient(base_url=processes.address, cookies=cookies, headers=headers, trust_env=False) as ada,
    ):
        await _until(ada, "/me", bool)
        run = (await ada.post("/deployments/billing/backups")).json()["run"]
        path = f"/tasks/api/v1/runs/{run}"
        async with processes.agent(token) as first:
            await _until(ada, f"{path}/tree", lambda tree: _progress_of_second_child(tree) >= 20)
            first.kill()
            await first.wait()

        async with processes.agent(token):
            finished = await _until(ada, path, lambda run: run["finished_at"] is not None)
            deployments = await _until(ada, "/deployments", lambda found: found[0]["backup"]["status"] != "requested")

    assert (finished["state"], finished["attempt"], finished["result"]) == ("succeeded", 2, 1280)
    assert deployments[0]["backup"]["status"] == "succeeded"
    assert [path.name for path in (tmp_path / "cluster").glob("*.json")] == ["billing-1.json"]


def _progress_of_second_child(tree: dict[str, Any]) -> float:
    children = tree["children"]
    return (children[1]["run"]["progress"]["percent"] or 0) if len(children) == 2 else 0
