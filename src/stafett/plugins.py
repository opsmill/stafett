"""Interfaces of the replaceable parts of Stafett."""

from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from importlib.metadata import entry_points
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from sqlalchemy import Table
from sqlalchemy.ext.asyncio import AsyncConnection

from ._errors import ConfigurationError

if TYPE_CHECKING:
    from .storage import Tables

IN_PROCESS_IDENTITY = "in-process"
"""Name of the worker inside the application process. No other worker can use it."""

MULTIPLE_SERVERS = "multiple_servers"
"""Capability of a plugin that works when several server processes share it."""


class Storage(ABC):
    """Saves the state in a SQL database.

    Stafett writes its statements with SQLAlchemy Core. A storage plugin supplies the parts that
    differ between databases.
    """

    capabilities: ClassVar[frozenset[str]] = frozenset()
    tables: "Tables"

    @abstractmethod
    async def migrate(self) -> None:
        """Create the tables or update them to the current version."""

    @abstractmethod
    async def check(self) -> None:
        """Raise `ConfigurationError` when the tables do not have the current version."""

    @abstractmethod
    def begin(self) -> AbstractAsyncContextManager[AsyncConnection]:
        """Open a write transaction. A row that it reads with FOR UPDATE cannot change before it ends."""

    @abstractmethod
    def read(self) -> AbstractAsyncContextManager[AsyncConnection]:
        """Open a connection that only reads."""

    @abstractmethod
    async def try_lock(self, connection: AsyncConnection, name: str) -> bool:
        """Take a named lock until the transaction ends. Return False when another transaction has it."""

    @abstractmethod
    async def insert_or_ignore(self, connection: AsyncConnection, table: Table, values: Mapping[str, Any]) -> bool:
        """Insert one row. Return False when a unique constraint already contains it."""


class Delivery(ABC):
    """Tells the server that a run is ready.

    A delivery only makes the start of a run faster. The server also checks the database regularly,
    so a lost message delays a run but does not lose it.
    """

    capabilities: ClassVar[frozenset[str]] = frozenset()

    async def start(self) -> None:  # noqa: B027 - optional method
        """Open connections. Called once before the other methods."""

    async def stop(self) -> None:  # noqa: B027 - optional method
        """Close connections."""

    @abstractmethod
    async def ready(self, queue: str, run_id: str) -> None:
        """Announce that a run can be claimed. This method logs its errors and does not raise them."""

    @abstractmethod
    async def wait(self, queues: Sequence[str], timeout: float) -> None:  # noqa: ASYNC109 - part of the protocol
        """Return when a run of one of these queues may be ready, or after `timeout` seconds."""


@dataclass(frozen=True, slots=True)
class WorkerIdentity:
    """Who a worker is and what it may do.

    For `queues`, `tasks` and `events`, None means no limit.
    """

    name: str
    queues: frozenset[str] | None = None
    tasks: frozenset[str] | None = None
    start_tasks: frozenset[str] = frozenset()
    """Tasks that the worker may start as children, in addition to those that it may execute."""
    events: frozenset[str] | None = frozenset()
    """Events that the worker may publish. An event can start a task, so the default is none.
    A name can end with `*`."""

    def may_use_queue(self, queue: str) -> bool:
        """Return whether the worker may receive runs of this queue."""
        return self.queues is None or queue in self.queues

    def may_execute(self, task: str) -> bool:
        """Return whether the worker may receive runs of this task."""
        return self.tasks is None or task in self.tasks

    def may_start(self, task: str, queue: str) -> bool:
        """Return whether the worker may start this task of this queue as a child."""
        return task in self.start_tasks or (self.may_execute(task) and self.may_use_queue(queue))

    def may_publish(self, event: str) -> bool:
        """Return whether the worker may publish an event with this name."""
        return self.events is None or any(
            event.startswith(name[:-1]) if name.endswith("*") else event == name for name in self.events
        )


class WorkerAuth(ABC):
    """Identifies the worker that sends a request."""

    def bind(self, storage: Storage, clock: Callable[[], Any]) -> None:  # noqa: B027 - optional method
        """Receive the storage and the clock of the server before the first request."""

    @abstractmethod
    async def authenticate(self, headers: Mapping[str, str]) -> WorkerIdentity | None:
        """Return the identity for the headers of a request, or None to refuse it."""


PluginGroup = Literal["stafett.storage", "stafett.delivery", "stafett.worker_auth"]


def load(group: PluginGroup, name: str) -> Callable[..., Any]:
    """Return a plugin class that an installed package registered with a Python entry point."""
    for entry_point in entry_points(group=group, name=name):
        return entry_point.load()
    available = ", ".join(sorted(entry_points(group=group).names)) or "none"
    raise ConfigurationError(f"No plugin {name!r} in the group {group!r}. Available: {available}")
