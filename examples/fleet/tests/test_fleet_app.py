"""Tests of the complete application: its own API, and its permissions."""

import asyncio
from collections.abc import AsyncGenerator, Callable
from pathlib import Path

import httpx
import pytest
from fleet.app import app
from fleet.tasks import tasks

Client = Callable[[str], httpx.AsyncClient]


@pytest.fixture
async def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[Client]:
    monkeypatch.setenv("FLEET_DATA", str(tmp_path))
    monkeypatch.setenv("FLEET_STEP_SECONDS", "0")
    clients = []

    def create(user: str) -> httpx.AsyncClient:
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            cookies={"user": user},
            headers={"content-type": "application/json"},
        )
        clients.append(client)
        return client

    async with app.router.lifespan_context(app):
        yield create
        for client in clients:
            await client.aclose()


async def test_permissions_of_the_application_apply_to_runs(client: Client) -> None:
    ada, noor, sam = client("ada"), client("noor"), client("sam")
    billing = (await ada.post("/deployments/billing/backups")).json()["run"]
    inventory = (await noor.post("/deployments/inventory/backups")).json()["run"]
    runs = "/tasks/api/v1/runs"

    assert (await noor.post("/deployments/billing/backups")).status_code == 404
    assert (await sam.post("/deployments/inventory/backups")).status_code == 403
    assert (await noor.get(f"{runs}/{billing}")).status_code == 403
    assert (await sam.get(f"{runs}/{inventory}")).status_code == 200
    assert (await sam.post(f"{runs}/{inventory}/cancel")).status_code == 403
    assert [run["id"] for run in (await sam.get(runs)).json()] == [inventory]
    assert (await noor.get("/tasks/api/v1/schedules")).status_code == 403
    assert (await client("unknown").get(runs)).json() == []
    assert (await client("unknown").get(f"{runs}/{inventory}")).status_code == 403

    assert (await noor.post(f"{runs}/{inventory}/cancel")).json()["state"] == "cancelled"
    assert (await ada.post(f"{runs}/{billing}/cancel")).json()["state"] == "cancelled"


async def test_change_by_hand_is_repaired(client: Client) -> None:
    noor = client("noor")
    await noor.post("/devices/par-leaf2/drift")
    run = (await noor.post("/drift-detection", json={"site": "paris"})).json()["run"]

    assert (await tasks.wait(run, 20)).result == 1
    async with asyncio.timeout(10):
        while (await app.state.network.read("par-leaf2"))["config"].endswith("192.0.2.66"):  # noqa: ASYNC110
            await asyncio.sleep(0.02)


async def test_page_is_served(client: Client) -> None:
    response = await client("ada").get("/")

    assert response.status_code == 200
    assert "<title>Fleet</title>" in response.text
