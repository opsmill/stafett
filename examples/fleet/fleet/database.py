"""The database of the application. It existed before Stafett and does not depend on it."""

from datetime import UTC, datetime

from sqlalchemy import ForeignKey, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from .settings import Settings


class Base(DeclarativeBase):
    """Base of the models."""


class User(Base):
    """A person who signs in."""

    __tablename__ = "users"

    name: Mapped[str] = mapped_column(primary_key=True)
    role: Mapped[str]  # admin, operator or viewer
    team: Mapped[str]


class Device(Base):
    """A network device and the configuration that it should have."""

    __tablename__ = "devices"

    name: Mapped[str] = mapped_column(primary_key=True)
    site: Mapped[str]
    team: Mapped[str]
    version: Mapped[str]
    intended_config: Mapped[str]


class Deployment(Base):
    """An application that runs in the cluster."""

    __tablename__ = "deployments"

    name: Mapped[str] = mapped_column(primary_key=True)
    team: Mapped[str]


class Backup(Base):
    """A backup that a user requested."""

    __tablename__ = "backups"

    id: Mapped[int] = mapped_column(primary_key=True)
    deployment: Mapped[str] = mapped_column(ForeignKey("deployments.name"))
    requested_by: Mapped[str] = mapped_column(ForeignKey("users.name"))
    requested_at: Mapped[str] = mapped_column(default=lambda: datetime.now(UTC).isoformat(timespec="seconds"))
    status: Mapped[str] = mapped_column(default="requested")
    size_mb: Mapped[int | None]


Sessions = async_sessionmaker[AsyncSession]


def create_engine(settings: Settings) -> AsyncEngine:
    """Return the engine of the application."""
    settings.data.mkdir(parents=True, exist_ok=True)
    return create_async_engine(settings.url)


async def prepare(engine: AsyncEngine) -> None:
    """Create the tables and the first records. A real application uses a migration tool."""
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with AsyncSession(engine) as session, session.begin():
        if (await session.scalar(select(func.count()).select_from(User))) == 0:
            session.add_all(
                [
                    User(name="ada", role="admin", team="platform"),
                    User(name="noor", role="operator", team="network"),
                    User(name="sam", role="viewer", team="network"),
                    Deployment(name="billing", team="platform"),
                    Deployment(name="inventory", team="network"),
                    *(
                        Device(
                            name=name,
                            site=site,
                            team="network",
                            version="4.30",
                            intended_config=f"hostname {name}\nntp server 10.0.0.1",
                        )
                        for name, site in (("par-leaf1", "paris"), ("par-leaf2", "paris"), ("rom-leaf1", "rome"))
                    ),
                ]
            )
