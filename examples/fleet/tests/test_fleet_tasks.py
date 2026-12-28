"""Tests of the tasks without a web server, an agent process or a database server."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fleet.agent import agent_tasks, back_up_deployment, create_cluster_backup
from fleet.database import Backup, Device, Sessions, create_engine, prepare
from fleet.settings import Settings
from fleet.simulators import Cluster, Network
from fleet.tasks import Resources, declare_schedules, detect_drift, restore_configuration, tasks, upgrade_device
from sqlalchemy import select

from stafett import RunState
from stafett.testing import TaskTester, running_in_memory

INTENDED = "hostname par-leaf1\nntp server 10.0.0.1"


@pytest.fixture
async def resources(tmp_path: Path) -> AsyncGenerator[Resources]:
    engine = create_engine(Settings(data=tmp_path, database_url=""))
    await prepare(engine)
    sessions = Sessions(engine, expire_on_commit=False)
    network = Network(tmp_path / "network", step_seconds=0)
    async with sessions() as session:
        for device in await session.scalars(select(Device)):
            await network.add(device.name, device.intended_config, device.version)
    yield Resources(sessions, network)
    await engine.dispose()


@pytest.fixture
def cluster(tmp_path: Path) -> Cluster:
    return Cluster(tmp_path / "cluster", step_seconds=0)


@pytest.fixture
async def tester(resources: Resources, cluster: Cluster) -> AsyncGenerator[TaskTester]:
    now = datetime(2027, 1, 4, 9, 30, tzinfo=UTC)
    async with running_in_memory(tasks, resources={tasks: resources, agent_tasks: cluster}, now=now) as tester:
        yield tester


async def test_backup_is_recorded_in_the_application(
    tester: TaskTester, resources: Resources, cluster: Cluster
) -> None:
    async with resources.sessions() as session, session.begin():
        session.add(Backup(id=1, deployment="billing", requested_by="ada"))

    run = await tester.run(back_up_deployment, "billing", context={"backup": 1})
    await tester.settle()

    assert (run.state, run.result) == (RunState.SUCCEEDED, 1280)
    assert await cluster.list_backups() == ["billing-1"]
    async with resources.sessions() as session:
        backup = await session.get_one(Backup, 1)
    assert (backup.status, backup.size_mb) == ("succeeded", 1280)


async def test_failed_backup_is_recorded(
    tester: TaskTester, resources: Resources, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(self: Cluster, deployment: str) -> str:
        raise ConnectionError("the cluster does not answer")

    monkeypatch.setattr(Cluster, "create_backup", fail)
    async with resources.sessions() as session, session.begin():
        session.add(Backup(id=1, deployment="billing", requested_by="ada"))

    run = await tester.run(back_up_deployment, "billing", context={"backup": 1})
    await tester.settle()

    assert run.state is RunState.FAILED
    (child,) = await tasks.list_runs(task=create_cluster_backup)
    assert child.error is not None
    assert child.error.message == "the cluster does not answer"
    async with resources.sessions() as session:
        assert (await session.get_one(Backup, 1)).status == "failed"


async def test_only_a_device_that_drifted_is_repaired(tester: TaskTester, resources: Resources) -> None:
    await resources.network.change("par-leaf1", config="changed by hand")

    run = await tester.run(detect_drift, context={"user": "noor", "team": "network"})
    await tester.settle()

    assert run.result == 1
    (repair,) = await tasks.list_runs(task=restore_configuration)
    assert (repair.resource, repair.state) == ("par-leaf1", RunState.SUCCEEDED)
    assert repair.context == {"user": "noor", "team": "network"}
    assert (await resources.network.read("par-leaf1"))["config"] == INTENDED


async def test_drift_is_checked_every_hour(tester: TaskTester, resources: Resources) -> None:
    await declare_schedules()
    await declare_schedules()  # The application starts a second time.
    await tester.advance(timedelta(minutes=30))
    assert len(await tasks.list_runs(task=detect_drift)) == 1

    await resources.network.change("par-leaf1", config="changed by hand")
    await tester.advance(timedelta(hours=1))

    assert len(await tasks.list_runs(task=detect_drift)) == 2
    (repair,) = await tasks.list_runs(task=restore_configuration)
    assert repair.context == {"user": "schedule", "team": "network"}


async def test_upgrade_starts_in_its_change_window(tester: TaskTester, resources: Resources) -> None:
    window = tester.clock() + timedelta(hours=8)
    run = await tasks.start(
        upgrade_device, "par-leaf1", "4.32", at=window, start_within=timedelta(minutes=15), resource="par-leaf1"
    )
    await tester.advance(timedelta(hours=7))
    assert (await tasks.get_run(run.id)).state is RunState.PENDING

    await tester.advance(timedelta(hours=1))

    assert (await tasks.get_run(run.id)).state is RunState.SUCCEEDED
    assert (await resources.network.read("par-leaf1"))["version"] == "4.32"
    async with resources.sessions() as session:
        assert (await session.get_one(Device, "par-leaf1")).version == "4.32"
