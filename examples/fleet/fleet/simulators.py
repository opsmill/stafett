"""Simulated systems outside the application: a network and a cluster. Each one is a directory."""

import asyncio
import json
from pathlib import Path
from typing import Any


async def _read(path: Path) -> dict[str, Any]:
    return json.loads(await asyncio.to_thread(path.read_text))


async def _write(path: Path, data: dict[str, Any]) -> None:
    def write() -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(data, indent=2))
        temporary.replace(path)

    await asyncio.to_thread(write)


class Network:
    """Devices that can be read and changed over a management connection."""

    def __init__(self, directory: Path, step_seconds: float) -> None:
        self.directory = directory
        self.step_seconds = step_seconds

    def _path(self, device: str) -> Path:
        return self.directory / f"{device}.json"

    async def add(self, device: str, config: str, version: str) -> None:
        """Connect a device to the network, unless it is already connected."""
        if not await asyncio.to_thread(self._path(device).exists):
            await _write(self._path(device), {"config": config, "version": version})

    async def read(self, device: str) -> dict[str, Any]:
        """Return the running configuration and the software version of a device."""
        await asyncio.sleep(self.step_seconds / 2)
        return await _read(self._path(device))

    async def change(self, device: str, **values: str) -> None:
        """Change the configuration or the software version of a device."""
        await asyncio.sleep(self.step_seconds)
        await _write(self._path(device), {**await _read(self._path(device)), **values})


class Cluster:
    """A cluster that creates backups in the background."""

    STEPS = 10

    def __init__(self, directory: Path, step_seconds: float) -> None:
        self.directory = directory
        self.step_seconds = step_seconds

    async def create_backup(self, deployment: str) -> str:
        """Start a backup and return its identifier. Each call starts another backup."""
        number = len(await self.list_backups()) + 1
        backup_id = f"{deployment}-{number}"
        await _write(self.directory / f"{backup_id}.json", {"deployment": deployment, "completed_steps": 0})
        return backup_id

    async def list_backups(self) -> list[str]:
        """Return the identifiers of all backups."""
        return await asyncio.to_thread(lambda: sorted(path.stem for path in self.directory.glob("*.json")))

    async def next_step(self, backup_id: str) -> tuple[float, int]:
        """Wait for some progress. Return the percentage and the size in megabytes."""
        await asyncio.sleep(self.step_seconds)
        path = self.directory / f"{backup_id}.json"
        backup = await _read(path)
        steps = min(backup["completed_steps"] + 1, self.STEPS)
        await _write(path, {**backup, "completed_steps": steps})
        return 100 * steps / self.STEPS, steps * 128
