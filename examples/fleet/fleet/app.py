"""The web application. The comments that start with "Stafett" mark what the integration adds."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from pydantic import AwareDatetime, BaseModel
from sqlalchemy import select

import stafett
from stafett import AccessRequest
from stafett.auth import WorkerTokens
from stafett.storage import SQLStorage

from .agent import back_up_deployment
from .database import Backup, Deployment, Device, Sessions, User, create_engine, prepare
from .settings import Settings
from .simulators import Network
from .tasks import declare_schedules, detect_drift, tasks, upgrade_device
from .users import CurrentUser, Session, can_change, can_view, find_user


# Stafett: the permissions of the application decide what a user can do with runs.
async def authorize(access: AccessRequest) -> bool:
    """Return whether the signed-in user may do this action through the API of Stafett."""
    user = await find_user(access.request)
    if user is None:
        return False
    if access.action == "manage" or access.run is None:
        return user.role == "admin"
    team = access.run.context.get("team")
    return can_view(user, team) if access.action == "view" else can_change(user, team or "")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Prepare the database and the simulated network, then run the application."""
    settings = Settings()
    engine = create_engine(settings)
    await prepare(engine)
    app.state.sessions = Sessions(engine, expire_on_commit=False)
    app.state.network = Network(settings.data / "network", settings.step_seconds)
    async with app.state.sessions() as session:
        for device in await session.scalars(select(Device)):
            await app.state.network.add(device.name, device.intended_config, device.version)

    # Stafett: use the database of the application, and run a worker in this process.
    storage = SQLStorage(engine)
    await storage.migrate()
    tasks.configure(
        storage=storage,
        worker_auth=WorkerTokens(),
        authorize=authorize,
        settings=stafett.Settings(
            lease_seconds=settings.lease_seconds,
            report_interval_seconds=settings.lease_seconds / 10,
            maintenance_interval_seconds=1,
        ),
    )
    async with tasks.running():
        await declare_schedules()
        yield

    await engine.dispose()


app = FastAPI(title="Fleet", lifespan=lifespan)


@app.middleware("http")
async def open_session(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    """Give each request a database session."""
    async with app.state.sessions() as session:
        request.state.session = session
        return await call_next(request)


# Stafett: add the API for workers and for the page.
app.mount("/tasks", tasks.asgi())


@app.get("/", include_in_schema=False)
async def page() -> FileResponse:
    """Return the page of the application."""
    return FileResponse(Path(__file__).parent / "page.html")


class SignIn(BaseModel):
    """The user who signs in."""

    name: str


@app.get("/users")
async def list_users(session: Session) -> list[str]:
    """Return the names for the sign-in list of this example."""
    return list(await session.scalars(select(User.name).order_by(User.name)))


@app.post("/sign-in")
async def sign_in(body: SignIn, session: Session, response: Response) -> dict[str, str]:
    """Sign in without a password, because this is an example."""
    user = await session.get(User, body.name)
    if user is None:
        raise HTTPException(404, "Unknown user")
    response.set_cookie("user", user.name, httponly=True, samesite="strict")
    return {"name": user.name, "role": user.role, "team": user.team}


@app.get("/me")
async def me(user: CurrentUser) -> dict[str, str]:
    """Return the signed-in user."""
    return {"name": user.name, "role": user.role, "team": user.team}


@app.get("/devices")
async def list_devices(user: CurrentUser, session: Session) -> list[dict[str, Any]]:
    """Return the devices of the user's team."""
    devices = await session.scalars(select(Device).order_by(Device.name))
    return [
        {
            "name": device.name,
            "site": device.site,
            "version": device.version,
            "can_change": can_change(user, device.team),
        }
        for device in devices
        if can_view(user, device.team)
    ]


@app.get("/deployments")
async def list_deployments(user: CurrentUser, session: Session) -> list[dict[str, Any]]:
    """Return the deployments of the user's team, each with its last backup."""
    result = []
    for deployment in await session.scalars(select(Deployment).order_by(Deployment.name)):
        if can_view(user, deployment.team):
            statement = select(Backup).where(Backup.deployment == deployment.name).order_by(Backup.id.desc()).limit(1)
            last = await session.scalar(statement)
            result.append(
                {
                    "name": deployment.name,
                    "can_change": can_change(user, deployment.team),
                    "backup": last and {"status": last.status, "size_mb": last.size_mb, "at": last.requested_at},
                }
            )
    return result


@app.post("/deployments/{name}/backups", status_code=202)
async def back_up(name: str, user: CurrentUser, session: Session) -> dict[str, Any]:
    """Request a backup."""
    deployment = await session.get(Deployment, name)
    if deployment is None or not can_view(user, deployment.team):
        raise HTTPException(404, "Unknown deployment")
    if not can_change(user, deployment.team):
        raise HTTPException(403, "You cannot back up this deployment")
    backup = Backup(deployment=name, requested_by=user.name)
    session.add(backup)
    await session.flush()
    # Stafett: the run is part of this transaction, so the backup and its run exist together or not at all.
    run = await tasks.start(
        back_up_deployment,
        name,
        session=session,
        resource=name,
        context={"user": user.name, "team": deployment.team, "backup": backup.id},
    )
    await session.commit()
    return {"backup": backup.id, "run": run.id}


class DriftRequest(BaseModel):
    """What to check."""

    site: str | None = None


@app.post("/drift-detection", status_code=202)
async def start_drift_detection(body: DriftRequest, user: CurrentUser) -> dict[str, str]:
    """Check the devices now, in addition to the check of each hour."""
    if not can_change(user, "network"):
        raise HTTPException(403, "You cannot check the devices")
    run = await tasks.start(detect_drift, site=body.site, context={"user": user.name, "team": "network"})
    return {"run": run.id}


class Upgrade(BaseModel):
    """A software version, and optionally the start of the change window."""

    version: str
    at: AwareDatetime | None = None


async def _device(name: str, user: User, session: Session) -> Device:
    device = await session.get(Device, name)
    if device is None or not can_view(user, device.team):
        raise HTTPException(404, "Unknown device")
    if not can_change(user, device.team):
        raise HTTPException(403, "You cannot change this device")
    return device


@app.post("/devices/{name}/upgrades", status_code=202)
async def upgrade(name: str, body: Upgrade, user: CurrentUser, session: Session) -> dict[str, Any]:
    """Upgrade a device now or in a change window."""
    device = await _device(name, user, session)
    start: datetime | None = body.at
    run = await tasks.start(
        upgrade_device,
        name,
        body.version,
        at=start,
        # Stafett: an upgrade that cannot start within 15 minutes of its window fails instead of starting late.
        start_within=timedelta(minutes=15) if start else None,
        resource=name,
        context={"user": user.name, "team": device.team},
    )
    return {"run": run.id}


@app.post("/devices/{name}/drift", status_code=204)
async def simulate_drift(name: str, user: CurrentUser, session: Session) -> None:
    """Change the running configuration, as a person on the device would. For this example only."""
    device = await _device(name, user, session)
    await app.state.network.change(name, config=device.intended_config + "\nntp server 192.0.2.66")
