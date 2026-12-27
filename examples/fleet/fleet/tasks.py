"""Tasks, triggers and schedules of the application. They run inside its own process."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from sqlalchemy import select, update

from stafett import RunContext, TaskApp, from_event, on_event

from .agent import agent_tasks, back_up_deployment
from .database import Backup, Device, Sessions, create_engine
from .settings import Settings
from .simulators import Network


@dataclass
class Resources:
    """What the tasks use."""

    sessions: Sessions
    network: Network


@asynccontextmanager
async def resources() -> AsyncGenerator[Resources]:
    """Open the connections of the tasks. A worker calls this once when it starts."""
    settings = Settings()
    engine = create_engine(settings)
    yield Resources(Sessions(engine, expire_on_commit=False), Network(settings.data / "network", settings.step_seconds))
    await engine.dispose()


tasks: TaskApp[Resources] = TaskApp(lifespan=resources)
tasks.include(agent_tasks)

Context = RunContext[Resources]


# Backups: the agent executes `back_up_deployment`, and the application records the outcome.


@tasks.task(on_worker_lost="retry")
async def record_backup(ctx: Context, run_id: str) -> None:
    """Copy the outcome of a backup run into the table of the application."""
    run = await tasks.get_run(run_id)
    async with ctx.resources.sessions() as session, session.begin():
        await session.execute(
            update(Backup).where(Backup.id == run.context["backup"]).values(status=run.state.value, size_mb=run.result)
        )


for state in ("succeeded", "failed", "cancelled"):
    tasks.trigger(
        on_event(f"stafett.run.{state}", where={"payload.task": back_up_deployment.name}),
        start=record_backup,
        inputs={"run_id": from_event("payload.run_id")},
    )


# Drift detection: one run compares each device, and an event starts a repair for each difference.


@tasks.task(on_worker_lost="retry", retries=2, retry_delay=10)
async def check_device(ctx: Context, device: str) -> bool:
    """Compare a device with its intended configuration."""
    async with ctx.resources.sessions() as session:
        record = await session.get_one(Device, device)
    running = await ctx.resources.network.read(device)
    if running["config"] == record.intended_config:
        ctx.log(f"{device} has the intended configuration")
        return False
    ctx.log(f"{device} has drifted", level="warning")
    # The team of the device can view the repair, even when the schedule started this check.
    await ctx.publish("device.drift_detected", device, {"running": running["config"]}, context={"team": record.team})
    return True


@tasks.task(on_worker_lost="retry")
async def detect_drift(ctx: Context, site: str | None = None) -> int:
    """Check every device, or those of one site. Return the number of devices that have drifted."""
    async with ctx.resources.sessions() as session:
        statement = select(Device.name).order_by(Device.name)
        devices = (await session.scalars(statement.where(Device.site == site) if site else statement)).all()
    ctx.progress(0, f"Checking {len(devices)} devices")
    drifted = await asyncio.gather(*(ctx.run(check_device, device, key=device) for device in devices))
    ctx.progress(100, f"{sum(drifted)} of {len(devices)} devices have drifted")
    return sum(drifted)


@tasks.task(on_worker_lost="wait_for_operator", concurrency_key="device")
async def restore_configuration(ctx: Context, device: str) -> None:
    """Write the intended configuration. After an interruption, an operator checks the device first."""
    async with ctx.resources.sessions() as session:
        record = await session.get_one(Device, device)
    ctx.progress(50, "Writing the intended configuration")
    await ctx.resources.network.change(device, config=record.intended_config)
    ctx.progress(100, "The device has the intended configuration")


tasks.trigger(on_event("device.drift_detected"), start=restore_configuration, inputs={"device": from_event("resource")})


# Software upgrades: they start in a change window, and one device has at most one change at once.


@tasks.task(on_worker_lost="wait_for_operator", concurrency_key="device")
async def upgrade_device(ctx: Context, device: str, version: str) -> None:
    """Install a software version on a device."""
    for percent, step in ((20, "Copying the image"), (50, "Restarting the device"), (80, "Verifying the version")):
        ctx.progress(percent, step, step=step)
        ctx.log(step)
        if percent == 50:
            await ctx.resources.network.change(device, version=version)
        else:
            await ctx.resources.network.read(device)
    async with ctx.resources.sessions() as session, session.begin():
        await session.execute(update(Device).where(Device.name == device).values(version=version))
    ctx.progress(100, f"The device runs version {version}")


async def declare_schedules() -> None:
    """Save the schedules. The application calls this each time it starts, and the key prevents duplicates."""
    await tasks.schedule(detect_drift, cron="0 * * * *", key="hourly-drift", context={"user": "schedule"})
