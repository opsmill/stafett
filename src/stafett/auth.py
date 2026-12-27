"""Worker tokens, the authentication method that Stafett supplies."""

import hashlib
import secrets
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime

from sqlalchemy import select

from ._errors import ConfigurationError, InvalidInputError, NotFoundError
from .plugins import IN_PROCESS_IDENTITY, Storage, WorkerAuth, WorkerIdentity

__all__ = ["WorkerTokens"]

TOKEN_PREFIX = "stafett_"


def _hash(token: str) -> str:
    # The token contains 256 random bits, so a slow password hash would add nothing.
    return hashlib.sha256(token.encode()).hexdigest()


def _optional(values: Iterable[str] | None) -> list[str] | None:
    return None if values is None else sorted(set(values))


class WorkerTokens(WorkerAuth):
    """Identifies workers with tokens. The database contains only a hash of each token."""

    def __init__(self) -> None:
        self._storage: Storage | None = None
        self._clock: Callable[[], datetime] | None = None

    def bind(self, storage: Storage, clock: Callable[[], datetime]) -> None:
        """Receive the storage and the clock of the server."""
        self._storage = storage
        self._clock = clock

    def _bound(self) -> tuple[Storage, Callable[[], datetime]]:
        if self._storage is None or self._clock is None:
            raise ConfigurationError("WorkerTokens is not part of a configured TaskApp")
        return self._storage, self._clock

    async def create(
        self,
        name: str,
        *,
        queues: Iterable[str],
        tasks: Iterable[str] | None = None,
        start_tasks: Iterable[str] = (),
        events: Iterable[str] = (),
    ) -> str:
        """Create a token and return it. It cannot be read again later.

        Args:
            name: Name of the worker identity.
            queues: Queues from which the worker receives runs.
            tasks: Tasks that the worker may execute. None allows every task of its queues.
            start_tasks: Tasks that it may start as children, in addition to those that it may execute.
            events: Events that it may publish. A name can end with `*`.
        """
        storage, clock = self._bound()
        if not name or len(name) > 200:
            raise InvalidInputError("The name of a worker token must have 1 to 200 characters")
        if name == IN_PROCESS_IDENTITY:
            raise InvalidInputError(f"The name {name!r} is reserved for the worker inside the application process")
        token = TOKEN_PREFIX + secrets.token_urlsafe(32)
        values = {
            "name": name,
            "token_hash": _hash(token),
            "queues": sorted(set(queues)),
            "tasks": _optional(tasks),
            "start_tasks": sorted(set(start_tasks)),
            "events": sorted(set(events)),
            "created_at": clock(),
        }
        table = storage.tables.worker_tokens
        async with storage.begin() as connection:
            # The name of a revoked token can be used again, so an operator can replace a token.
            await connection.execute(table.delete().where(table.c.name == name, table.c.revoked_at.is_not(None)))
            if not await storage.insert_or_ignore(connection, table, values):
                raise InvalidInputError(f"A worker token named {name!r} already exists")
        return token

    async def revoke(self, name: str) -> None:
        """Revoke a token. The next request with it is refused."""
        storage, clock = self._bound()
        table = storage.tables.worker_tokens
        async with storage.begin() as connection:
            result = await connection.execute(
                table.update().where(table.c.name == name, table.c.revoked_at.is_(None)).values(revoked_at=clock())
            )
            if result.rowcount == 0:
                raise NotFoundError(f"No active worker token named {name!r}")

    async def authenticate(self, headers: Mapping[str, str]) -> WorkerIdentity | None:
        """Return the identity of the token in the Authorization header."""
        storage, _ = self._bound()
        scheme, _, token = headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            return None
        table = storage.tables.worker_tokens
        async with storage.read() as connection:
            statement = select(table).where(table.c.token_hash == _hash(token), table.c.revoked_at.is_(None))
            row = (await connection.execute(statement)).mappings().first()
        if row is None:
            return None
        return WorkerIdentity(
            name=row["name"],
            queues=frozenset(row["queues"]),
            tasks=None if row["tasks"] is None else frozenset(row["tasks"]),
            start_tasks=frozenset(row["start_tasks"]),
            events=frozenset(row["events"]),
        )
