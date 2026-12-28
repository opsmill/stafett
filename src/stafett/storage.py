"""Storage in SQLite and PostgreSQL, the tables and their migrations."""

import asyncio
from collections.abc import AsyncGenerator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from datetime import UTC, datetime
from typing import Any, ClassVar

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    Connection,
    DateTime,
    Dialect,
    Float,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    false,
    func,
    inspect,
    select,
    text,
)
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import CreateSchema
from sqlalchemy.types import TypeDecorator

from ._errors import ConfigurationError
from .plugins import MULTIPLE_SERVERS, Storage

SCHEMA_VERSION = 2
"""Version of the tables that this version of Stafett needs."""

DEFAULT_TABLE_PREFIX = "stafett_"


class UTCDateTime(TypeDecorator[datetime]):
    """A time in UTC, also on a database that does not store time zones."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        """Convert to UTC before saving."""
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError("A time without a time zone cannot be saved")
        return value.astimezone(UTC)

    def process_result_value(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        """Return a time with a time zone."""
        if value is None:
            return None
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _json() -> JSON:
    return JSON(none_as_null=True).with_variant(postgresql.JSONB(none_as_null=True), "postgresql")


class Tables:
    """The tables of Stafett, with the prefix and the schema that the application chose."""

    def __init__(self, table_prefix: str = DEFAULT_TABLE_PREFIX, schema: str | None = None) -> None:
        self.metadata = MetaData(schema=schema)
        name = table_prefix

        self.meta = Table(
            f"{name}meta",
            self.metadata,
            Column("key", String(100), primary_key=True),
            Column("value", String(200), nullable=False),
        )
        self.runs = Table(
            f"{name}runs",
            self.metadata,
            Column("id", String(36), primary_key=True),
            Column("task", String(200), nullable=False),
            Column("queue", String(200), nullable=False),
            Column("state", String(20), nullable=False),
            Column("inputs", _json(), nullable=False),
            Column("result", _json()),
            Column("error", _json()),
            Column("failure_reason", String(20)),
            Column("context", _json(), nullable=False),
            Column("resource", String(500)),
            Column("priority", Integer, nullable=False),
            Column("available_at", UTCDateTime, nullable=False),
            Column("start_before", UTCDateTime),
            Column("key", String(500)),
            Column("parent_id", String(36)),
            Column("root_id", String(36), nullable=False),
            Column("child_key", String(500)),
            Column("parent_attempt", Integer),
            Column("concurrency_key", String(700)),
            Column("concurrency_limit", Integer),
            Column("attempt", Integer, nullable=False),
            Column("confirmed", Boolean, nullable=False),
            Column("failures", Integer, nullable=False),
            Column("losses", Integer, nullable=False),
            Column("retries", Integer, nullable=False),
            Column("retry_delay", Float, nullable=False),
            Column("timeout", Float),
            Column("on_worker_lost", String(20), nullable=False),
            Column("worker_id", String(36)),
            Column("worker_identity", String(200)),
            Column("lease_expires_at", UTCDateTime),
            Column("cancel_requested", Boolean, nullable=False),
            Column("event_id", String(36)),
            Column("schedule_id", String(36)),
            Column("chain_length", Integer, nullable=False),
            Column("progress", _json()),
            Column("checkpoint", _json()),
            Column("version", Integer, nullable=False),
            Column("created_at", UTCDateTime, nullable=False),
            Column("started_at", UTCDateTime),
            Column("finished_at", UTCDateTime),
            UniqueConstraint("task", "key", name=f"{name}runs_key"),
            UniqueConstraint("parent_id", "child_key", name=f"{name}runs_child_key"),
            Index(f"{name}runs_claim", "state", "queue", "priority", "available_at"),
            Index(f"{name}runs_lease", "state", "lease_expires_at"),
            Index(f"{name}runs_start_before", "state", "start_before"),
            Index(f"{name}runs_concurrency", "concurrency_key", "state"),
            Index(f"{name}runs_root", "root_id"),
            Index(f"{name}runs_event", "event_id"),
            Index(f"{name}runs_task", "task", "id"),
        )
        self.attempts = Table(
            f"{name}attempts",
            self.metadata,
            Column("run_id", String(36), primary_key=True),
            Column("number", Integer, primary_key=True),
            Column("worker_id", String(36), nullable=False),
            Column("claimed_at", UTCDateTime, nullable=False),
            Column("started_at", UTCDateTime),
            Column("ended_at", UTCDateTime),
            Column("outcome", String(30)),
            Column("error", _json()),
        )
        self.logs = Table(
            f"{name}logs",
            self.metadata,
            Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
            Column("run_id", String(36), nullable=False),
            Column("attempt", Integer, nullable=False),
            Column("time", UTCDateTime, nullable=False),
            Column("level", String(10), nullable=False),
            Column("message", Text, nullable=False),
            Index(f"{name}logs_run", "run_id", "id"),
        )
        self.events = Table(
            f"{name}events",
            self.metadata,
            Column("id", String(36), primary_key=True),
            Column("name", String(200), nullable=False),
            Column("resource", String(500)),
            Column("payload", _json(), nullable=False),
            Column("context", _json(), nullable=False),
            Column("run_id", String(36)),
            Column("key", String(500)),
            Column("chain_length", Integer, nullable=False),
            Column("created_at", UTCDateTime, nullable=False),
            Column("processed_at", UTCDateTime),
            UniqueConstraint("run_id", "key", name=f"{name}events_key"),
            Index(f"{name}events_new", "processed_at", "id"),
        )
        self.triggers = Table(
            f"{name}triggers",
            self.metadata,
            Column("name", String(400), primary_key=True),
            Column("source", String(10), nullable=False),
            Column("event", String(200), nullable=False),
            Column("conditions", _json(), nullable=False),
            Column("task", String(200), nullable=False),
            Column("inputs", _json()),
            Column("enabled", Boolean, nullable=False),
        )
        self.trigger_matches = Table(
            f"{name}trigger_matches",
            self.metadata,
            Column("event_id", String(36), primary_key=True),
            Column("trigger_name", String(400), primary_key=True),
            Column("run_id", String(36)),
            Column("outcome", String(20), nullable=False),
            Column("error", Text),
        )
        self.schedules = Table(
            f"{name}schedules",
            self.metadata,
            Column("id", String(36), primary_key=True),
            Column("key", String(500), unique=True),
            Column("task", String(200), nullable=False),
            Column("inputs", _json(), nullable=False),
            Column("context", _json(), nullable=False),
            Column("at", UTCDateTime),
            Column("every_seconds", Float),
            Column("cron", String(200)),
            Column("timezone", String(100), nullable=False),
            Column("on_missed", String(10), nullable=False),
            Column("start_within_seconds", Float),
            Column("enabled", Boolean, nullable=False),
            Column("next_at", UTCDateTime),
            Column("last_at", UTCDateTime),
            Column("last_outcome", String(10)),
            Index(f"{name}schedules_next", "enabled", "next_at"),
        )
        self.workers = Table(
            f"{name}workers",
            self.metadata,
            Column("id", String(36), primary_key=True),
            Column("name", String(200), nullable=False),
            Column("identity", String(200), nullable=False),
            Column("queues", _json(), nullable=False),
            Column("tasks", _json(), nullable=False),
            Column("version", String(50), nullable=False),
            Column("slots", Integer, nullable=False),
            Column("last_seen_at", UTCDateTime, nullable=False),
            Column("stopped_at", UTCDateTime),
        )
        self.worker_tokens = Table(
            f"{name}worker_tokens",
            self.metadata,
            Column("name", String(200), primary_key=True),
            Column("token_hash", String(64), nullable=False, unique=True),
            Column("queues", _json()),
            Column("tasks", _json()),
            Column("start_tasks", _json(), nullable=False),
            Column("events", _json(), nullable=False),
            Column("created_at", UTCDateTime, nullable=False),
            Column("revoked_at", UTCDateTime),
        )


def upgrade(connection: Connection, table_prefix: str = DEFAULT_TABLE_PREFIX, schema: str | None = None) -> None:
    """Create the tables or update them to the current version.

    Call it from the application's own migration, for example from an Alembic revision:
    `stafett.storage.upgrade(op.get_bind())`.
    """
    tables = Tables(table_prefix, schema)
    if connection.dialect.name == "postgresql":
        # Two server processes can start at the same time.
        connection.execute(select(func.pg_advisory_xact_lock(func.hashtextextended(f"{table_prefix}migrate", 0))))
        if schema is not None:
            connection.execute(CreateSchema(schema, if_not_exists=True))
    version = _read_version(connection, tables)
    if version is not None and version > SCHEMA_VERSION:
        raise ConfigurationError(
            f"The Stafett tables have version {version}, but this version of Stafett supports {SCHEMA_VERSION}"
        )
    if version is None:
        tables.metadata.create_all(connection)
        connection.execute(tables.meta.insert().values(key="schema_version", value=str(SCHEMA_VERSION)))
        return
    # Add one block for each version, and do not change the earlier ones.
    if version < 2:
        _add_column(connection, tables.runs, "checkpoint")
    if version < SCHEMA_VERSION:
        statement = tables.meta.update().where(tables.meta.c.key == "schema_version")
        connection.execute(statement.values(value=str(SCHEMA_VERSION)))


def _add_column(connection: Connection, table: Table, name: str) -> None:
    prepare = connection.dialect.identifier_preparer
    kind = table.c[name].type.compile(dialect=connection.dialect)
    connection.execute(
        text(f"ALTER TABLE {prepare.format_table(table)} ADD COLUMN {prepare.format_column(table.c[name])} {kind}")
    )


def _read_version(connection: Connection, tables: Tables) -> int | None:
    if not inspect(connection).has_table(tables.meta.name, schema=tables.meta.schema):
        return None
    value = connection.execute(select(tables.meta.c.value).where(tables.meta.c.key == "schema_version")).scalar()
    return None if value is None else int(value)


class _SQLAlchemyStorage(Storage):
    """What SQLite and PostgreSQL have in common."""

    def __init__(
        self, engine: AsyncEngine, table_prefix: str = DEFAULT_TABLE_PREFIX, schema: str | None = None
    ) -> None:
        self.engine = engine
        self.tables = Tables(table_prefix, schema)
        self._table_prefix = table_prefix
        self._schema = schema

    async def migrate(self) -> None:
        """Create the tables or update them to the current version."""
        async with self.engine.begin() as connection:
            await connection.run_sync(upgrade, self._table_prefix, self._schema)

    async def check(self) -> None:
        """Raise `ConfigurationError` when the tables do not have the current version."""
        async with self.read() as connection:
            version = await connection.run_sync(_read_version, self.tables)
        if version != SCHEMA_VERSION:
            found = "do not exist" if version is None else f"have version {version}"
            raise ConfigurationError(
                f"The Stafett tables {found}, but version {SCHEMA_VERSION} is needed. "
                "Run `await storage.migrate()` or call `stafett.storage.upgrade` from your migrations"
            )


class PostgreSQLStorage(_SQLAlchemyStorage):
    """Saves the state in PostgreSQL. Several server processes can use it."""

    capabilities: ClassVar[frozenset[str]] = frozenset({MULTIPLE_SERVERS})

    def __init__(
        self, engine: AsyncEngine, table_prefix: str = DEFAULT_TABLE_PREFIX, schema: str | None = None
    ) -> None:
        # Each statement must read what other transactions committed before it, for example after it
        # took a lock. The application can use another isolation level for its own transactions.
        super().__init__(engine.execution_options(isolation_level="READ COMMITTED"), table_prefix, schema)

    def begin(self) -> AbstractAsyncContextManager[AsyncConnection]:
        """Open a write transaction."""
        return self.engine.begin()

    def read(self) -> AbstractAsyncContextManager[AsyncConnection]:
        """Open a connection that only reads."""
        return self.engine.connect()

    async def try_lock(self, connection: AsyncConnection, name: str) -> bool:
        """Take a transaction advisory lock, without waiting."""
        lock = func.pg_try_advisory_xact_lock(func.hashtextextended(f"{self._table_prefix}{name}", 0))
        return bool((await connection.execute(select(lock))).scalar())

    async def insert_or_ignore(self, connection: AsyncConnection, table: Table, values: Mapping[str, Any]) -> bool:
        """Insert one row unless a unique constraint already contains it."""
        statement = postgresql.insert(table).values(**values).on_conflict_do_nothing()
        return (await connection.execute(statement)).rowcount == 1


class SQLiteStorage(_SQLAlchemyStorage):
    """Saves the state in SQLite. Only one server process can use it."""

    def __init__(
        self, engine: AsyncEngine, table_prefix: str = DEFAULT_TABLE_PREFIX, schema: str | None = None
    ) -> None:
        super().__init__(engine, table_prefix, schema)
        self._write_lock = asyncio.Lock()
        # An in-memory database has a single connection, so a read cannot run during a write.
        self._read_lock = self._write_lock if isinstance(engine.pool, StaticPool) else nullcontext()

    @asynccontextmanager
    async def begin(self) -> AsyncGenerator[AsyncConnection]:
        """Open a write transaction that owns the write lock of the database from its start."""
        async with self._write_lock, self.engine.begin() as connection:
            # SQLite takes the write lock at the first write. A transaction that reads first can fail
            # with "database is locked", so this statement writes nothing but takes the lock.
            await connection.execute(self.tables.meta.update().where(false()).values(value=""))
            yield connection

    @asynccontextmanager
    async def read(self) -> AsyncGenerator[AsyncConnection]:
        """Open a connection that only reads."""
        async with self._read_lock, self.engine.connect() as connection:
            yield connection

    async def try_lock(self, connection: AsyncConnection, name: str) -> bool:
        """Return True, because a write transaction already excludes every other one."""
        return True

    async def insert_or_ignore(self, connection: AsyncConnection, table: Table, values: Mapping[str, Any]) -> bool:
        """Insert one row unless a unique constraint already contains it."""
        statement = sqlite.insert(table).values(**values).on_conflict_do_nothing()
        return (await connection.execute(statement)).rowcount == 1


def SQLStorage(
    engine: AsyncEngine, *, table_prefix: str = DEFAULT_TABLE_PREFIX, schema: str | None = None
) -> SQLiteStorage | PostgreSQLStorage:
    """Return the storage for the database of a SQLAlchemy engine.

    Args:
        engine: The application's async engine.
        table_prefix: Start of the name of each table.
        schema: PostgreSQL schema that contains the tables.
    """
    if engine.dialect.name == "postgresql":
        return PostgreSQLStorage(engine, table_prefix, schema)
    if engine.dialect.name == "sqlite":
        return SQLiteStorage(engine, table_prefix, schema)
    raise ConfigurationError(f"Stafett does not support the database {engine.dialect.name!r}")
