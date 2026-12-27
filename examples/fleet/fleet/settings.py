"""Settings of the application, from environment variables."""

import os
from dataclasses import dataclass, field
from pathlib import Path


def _data() -> Path:
    return Path(os.environ.get("FLEET_DATA", "data")).absolute()


@dataclass(frozen=True)
class Settings:
    """Where the application keeps its data, and how fast the simulated systems are."""

    data: Path = field(default_factory=_data)
    database_url: str = field(default_factory=lambda: os.environ.get("FLEET_DATABASE_URL", ""))
    step_seconds: float = field(default_factory=lambda: float(os.environ.get("FLEET_STEP_SECONDS", "1")))
    """Duration of one step of a simulated operation. The tests use 0."""

    lease_seconds: float = field(default_factory=lambda: float(os.environ.get("FLEET_LEASE_SECONDS", "10")))
    """How long a silent worker keeps its runs. This example uses less than the default of 45 seconds,
    so that a user can view the recovery without waiting."""

    @property
    def url(self) -> str:
        """Address of the database. The default is an SQLite file in the data directory."""
        return self.database_url or f"sqlite+aiosqlite:///{self.data / 'fleet.db'}"
