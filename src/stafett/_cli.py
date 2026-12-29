"""The `stafett` command."""

import argparse
import asyncio
import importlib
import logging
import os
import signal
import sys
from collections.abc import Sequence
from pathlib import Path

from ._app import TaskApp
from ._errors import ConfigurationError, StafettError

TOKEN_VARIABLE = "STAFETT_WORKER_TOKEN"


def _load(path: str) -> TaskApp:
    module_name, _, attribute = path.partition(":")
    if not attribute:
        raise ConfigurationError(f"{path!r} must have the form module:attribute, for example myapp.tasks:tasks")
    sys.path.insert(0, str(Path.cwd()))
    app = getattr(importlib.import_module(module_name), attribute, None)
    if not isinstance(app, TaskApp):
        raise ConfigurationError(f"{path!r} is not a TaskApp")
    return app


def _token(file: Path | None) -> str:
    token = file.read_text().strip() if file is not None else os.environ.get(TOKEN_VARIABLE, "")
    if not token:
        raise ConfigurationError(f"Give the worker token with --token-file or in the variable {TOKEN_VARIABLE}")
    return token


async def _work(arguments: argparse.Namespace) -> None:
    app = _load(arguments.app)
    token = _token(arguments.token_file)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(number, stop.set)
    await app.work(
        arguments.server,
        token=token,
        queues=arguments.queue,
        slots=arguments.slots,
        name=arguments.name,
        grace_seconds=arguments.grace,
        stop=stop,
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stafett", description="Commands of the Stafett library")
    commands = parser.add_subparsers(dest="command", required=True)
    worker = commands.add_parser("worker", help="Execute runs for a remote server")
    worker.add_argument("app", help="TaskApp with the tasks, for example myapp.tasks:tasks")
    worker.add_argument("--server", required=True, help="Address where the application mounts Stafett")
    worker.add_argument("--queue", action="append", required=True, help="Queue to receive runs from. Can be repeated")
    worker.add_argument("--token-file", type=Path, help=f"File with the token. Default: variable {TOKEN_VARIABLE}")
    worker.add_argument("--slots", type=int, default=10, help="Runs that execute at once (default: 10)")
    worker.add_argument("--name", help="Name of the worker (default: the host name)")
    worker.add_argument("--grace", type=float, default=30, help="Seconds that runs can take after a stop (default: 30)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the command and return its exit code."""
    arguments = _parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # httpx logs each request, which hides the messages of the worker.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(_work(arguments))
    except (StafettError, OSError, ImportError) as exc:
        print(f"stafett: {exc}", file=sys.stderr)
        return 1
    return 0
