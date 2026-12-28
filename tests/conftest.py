"""Fixtures: temporary PostgreSQL and Redis servers, and one empty storage for each test and database."""

import os
import pwd
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from collections.abc import AsyncGenerator, Generator, Sequence
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from testcontainers.community.redis import RedisContainer

from stafett.plugins import Storage
from stafett.storage import SQLStorage
from stafett.testing import Clock


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _postgres_program(name: str) -> str | None:
    found = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), key=lambda path: int(path.parts[-3]))
    return str(found[-1]) if found else shutil.which(name)


def _run_postgres_program(arguments: Sequence[str]) -> None:
    # PostgreSQL refuses to run as root, which is the user of many containers.
    user = "postgres" if os.geteuid() == 0 else None
    result = subprocess.run(arguments, user=user, capture_output=True, text=True, cwd="/", check=False)
    assert result.returncode == 0, result.stderr


@pytest.fixture(scope="session")
def postgres_url() -> Generator[str]:
    """Address of a PostgreSQL server. Set STAFETT_TEST_POSTGRES_URL to use an existing one."""
    if url := os.environ.get("STAFETT_TEST_POSTGRES_URL"):
        yield url
        return
    initdb, pg_ctl = _postgres_program("initdb"), _postgres_program("pg_ctl")
    if initdb is None or pg_ctl is None:
        pytest.skip("The PostgreSQL server programs are not installed")
    directory = Path(tempfile.mkdtemp(prefix="stafett-postgres-"))
    if os.geteuid() == 0:
        try:
            os.chown(directory, pwd.getpwnam("postgres").pw_uid, -1)
        except KeyError:
            pytest.skip("PostgreSQL cannot run as root, and there is no user named postgres")
    data, port = str(directory / "data"), _free_port()
    _run_postgres_program([initdb, "-D", data, "-U", "stafett", "--auth=trust", "--no-sync"])
    options = f"-p {port} -k {directory} -c listen_addresses=127.0.0.1 -c fsync=off -c max_connections=200"
    _run_postgres_program([pg_ctl, "-D", data, "-o", options, "-l", str(directory / "log"), "-w", "start"])
    try:
        yield f"postgresql+asyncpg://stafett@127.0.0.1:{port}/postgres"
    finally:
        _run_postgres_program([pg_ctl, "-D", data, "-m", "immediate", "-w", "stop"])
        shutil.rmtree(directory, ignore_errors=True)


def _docker_is_available() -> bool:
    program = shutil.which("docker")
    return program is not None and subprocess.run([program, "info"], capture_output=True, check=False).returncode == 0


def _redis_container() -> Generator[str]:
    # In CI, a missing Docker must cause an error, because a skipped test would hide that Redis is not checked.
    if not os.environ.get("CI") and not _docker_is_available():
        pytest.skip("Neither redis-server nor Docker is available")
    with RedisContainer("redis:7.4-alpine") as container:
        yield f"redis://{container.get_container_host_ip()}:{container.get_exposed_port(6379)}/0"


@pytest.fixture(scope="session")
def redis_url() -> Generator[str]:
    """Address of a Redis server.

    Set STAFETT_TEST_REDIS_URL to use an existing one. Without it, the tests start the installed `redis-server`, or a
    container if this program is not installed.
    """
    if url := os.environ.get("STAFETT_TEST_REDIS_URL"):
        yield url
        return
    program = shutil.which("redis-server")
    if program is None:
        yield from _redis_container()
        return
    port = _free_port()
    with subprocess.Popen(
        [program, "--port", str(port), "--save", "", "--appendonly", "no"], stdout=subprocess.DEVNULL
    ) as process:
        deadline = time.monotonic() + 10
        while True:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                break
            except OSError:
                assert time.monotonic() < deadline, "Redis did not start"
                time.sleep(0.05)
        yield f"redis://127.0.0.1:{port}/0"
        process.terminate()


@pytest.fixture(params=["sqlite", "postgresql"])
def database(request: pytest.FixtureRequest) -> str:
    """Name of the database. Each test that uses it runs once on SQLite and once on PostgreSQL."""
    return request.param


@pytest.fixture
async def storage(database: str, request: pytest.FixtureRequest, tmp_path: Path) -> AsyncGenerator[Storage]:
    """An empty storage after its migration."""
    if database == "sqlite":
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}")
        storage = SQLStorage(engine)
    else:
        engine = create_async_engine(request.getfixturevalue("postgres_url"), poolclass=NullPool)
        storage = SQLStorage(engine, schema=f"test_{uuid.uuid4().hex}")
    await storage.migrate()
    yield storage
    await engine.dispose()


@pytest.fixture
def clock() -> Clock:
    """The clock of the server, which moves only when the test moves it."""
    return Clock()
