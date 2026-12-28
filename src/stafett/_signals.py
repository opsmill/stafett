"""Notifications inside one server process."""

import asyncio
from collections.abc import Generator
from contextlib import contextmanager


class Listener:
    """Waits for the next notification of one name."""

    def __init__(self) -> None:
        self._event = asyncio.Event()

    def notify(self) -> None:
        """Record a notification."""
        self._event.set()

    async def wait(self, seconds: float) -> None:
        """Return after a notification or after a number of seconds."""
        try:
            async with asyncio.timeout(seconds):
                await self._event.wait()
        except TimeoutError:
            pass
        self._event.clear()


class Signals:
    """Tells listeners that something changed. Listeners read the change from the database.

    A listener must be registered before it reads the database. Otherwise it misses a change that
    happens between the read and the wait.
    """

    def __init__(self) -> None:
        self._listeners: dict[str, set[Listener]] = {}

    @contextmanager
    def listen(self, name: str) -> Generator[Listener]:
        """Register a listener."""
        listener = Listener()
        self._listeners.setdefault(name, set()).add(listener)
        try:
            yield listener
        finally:
            listeners = self._listeners[name]
            listeners.discard(listener)
            if not listeners:
                del self._listeners[name]

    def notify(self, name: str) -> None:
        """Wake up every listener of a name."""
        for listener in self._listeners.get(name, ()):
            listener.notify()
