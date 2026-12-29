"""The worker part: it asks for runs, executes them and reports what happens."""

import asyncio
import json
import logging
import random
import socket
import time
import traceback
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import timedelta
from importlib.metadata import version
from typing import TYPE_CHECKING, Any, Literal, TypeVar
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel

from ._context import RunContext
from ._errors import (
    ConfigurationError,
    InvalidInputError,
    LeaseLostError,
    NotFoundError,
    PermissionDeniedError,
    RunCancelledError,
    StafettError,
)
from ._json import clean_text, encode_json
from ._models import Progress, Run, new_id
from ._protocol import (
    MAX_ERROR_LENGTH,
    MAX_ERROR_TYPE_LENGTH,
    MAX_LOG_BYTES,
    MAX_LOGS,
    MAX_TRACEBACK_LENGTH,
    PROTOCOL_HEADER,
    PROTOCOL_VERSION,
    Assignment,
    EventResponse,
    LogLine,
    ReportResponse,
)
from ._tasks import Queue, Task, queue_names

if TYPE_CHECKING:
    from ._app import TaskApp
    from ._engine import Session

    StartChildInSession = Callable[[Run, str, str, dict[str, Any], timedelta | None, Session], Awaitable[Run]]

logger = logging.getLogger(__name__)

M = TypeVar("M", bound=BaseModel)
CancelReason = Literal["cancelled", "lost", "returned"]

_CLAIM_WAIT_SECONDS = 20
_REQUEST_SECONDS = 10
_RETRY_SECONDS = 0.5
_MAX_BACKOFF_SECONDS = 30
_MIN_REPORT_GAP_SECONDS = 0.2

_ERRORS: dict[str, type[StafettError]] = {
    "lease_lost": LeaseLostError,
    "cancelled": RunCancelledError,
    "forbidden": PermissionDeniedError,
    "unauthenticated": PermissionDeniedError,
    "incompatible": ConfigurationError,
    "not_found": NotFoundError,
    "invalid": InvalidInputError,
    "too_large": InvalidInputError,
}


class ServerUnavailableError(StafettError):
    """The server did not answer, or it cannot process requests now."""


class WorkerClient:
    """Sends the requests of the worker API."""

    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http

    async def request(self, path: str, body: Mapping[str, Any], seconds: float = _REQUEST_SECONDS) -> bytes | None:
        """Send one request. Return the body of the answer, or None when it has none."""
        content = encode_json("The request", body)
        try:
            # httpx does not apply its own timeout to the transport inside the application process.
            async with asyncio.timeout(seconds):
                response = await self._http.post(
                    f"worker/v1{path}",
                    content=content,
                    headers={"Content-Type": "application/json"},
                    timeout=seconds,
                )
        except (httpx.TransportError, TimeoutError) as exc:
            raise ServerUnavailableError(f"The server did not answer: {type(exc).__name__} {exc}") from exc
        if response.status_code == 204:
            return None
        if response.status_code == 200:
            return response.content
        try:
            error = response.json()["error"]
            code, message = error["code"], error["message"]
        except (json.JSONDecodeError, KeyError, TypeError):
            code, message = "", f"HTTP status {response.status_code}"
        if response.status_code >= 500 or code not in _ERRORS:
            raise ServerUnavailableError(f"{response.request.url}: {message}")
        raise _ERRORS[code](message)


class Execution:
    """One attempt of one run on this worker."""

    def __init__(self, worker: "Worker", assignment: Assignment, claimed_at: float) -> None:
        self._worker = worker
        self._client = worker.client
        self._assignment = assignment
        self.run = assignment.run
        self._path = f"/runs/{self.run.id}"
        # The lease starts when the server processes a request, which is after the worker sent it. The
        # worker counts from the time of sending, so it always stops before the server gives up.
        self._lease_ends = claimed_at + assignment.lease_seconds
        self._progress: Progress | None = None
        self._logs: list[LogLine] = []
        self._changed = asyncio.Event()
        self._finished = asyncio.Event()
        self.max_payload_bytes = assignment.max_payload_bytes
        self._waiting: set[asyncio.Task[Any]] = set()
        self._reason: CancelReason | None = None
        self._function: asyncio.Task[None] | None = None
        self._outcome: dict[str, Any] = {}

    # Called by RunContext

    def report_progress(self, progress: Progress) -> None:
        """Send this progress with the next report."""
        self._progress = progress
        self._changed.set()

    def report_log(self, line: LogLine) -> None:
        """Send this log line with the next report."""
        self._logs.append(line)
        self._changed.set()

    def cancel(self, reason: CancelReason) -> None:
        """Cancel the task function. The first reason is kept."""
        if self._reason is None:
            self._reason = reason
            if self._function is not None:
                self._function.cancel()

    def stop(self, reason: CancelReason) -> asyncio.CancelledError:
        """Cancel the task function from one of its own calls. Return the error that this call must raise."""
        if asyncio.current_task() is self._function:
            self._reason = self._reason or reason
        else:
            self.cancel(reason)
        return asyncio.CancelledError()

    async def save_checkpoint(self, data: dict[str, Any]) -> None:
        """Save data for the next attempt before the function continues."""
        await self._send("/report", {"attempt": self.run.attempt, "checkpoint": data})

    async def start_child(
        self,
        key: str,
        task: str,
        inputs: dict[str, Any],
        start_within: timedelta | None,
        session: "Session | None" = None,
    ) -> Run:
        """Start a child run, in the transaction of the application when it gives a session."""
        if session is not None:
            start = self._worker.start_child_in_session
            if start is None:
                raise ConfigurationError("Only a worker inside the application process can start a child in a session")
            return await start(self.run, key, task, inputs, start_within, session)
        body: dict[str, Any] = {"attempt": self.run.attempt, "key": key, "task": task, "inputs": inputs}
        if start_within is not None:
            body["start_within_seconds"] = start_within.total_seconds()
        return Run.model_validate_json(await self._send("/children", body))

    async def wait_for_child(self, child_id: str) -> Run:
        """Wait for a child without using an execution slot."""
        body = {"attempt": self.run.attempt, "wait": _CLAIM_WAIT_SECONDS}
        current = asyncio.current_task()
        assert current is not None
        if self._finished.is_set():
            raise asyncio.CancelledError
        self._waiting.add(current)
        if len(self._waiting) == 1:
            self._worker.change_slots(+1)
        try:
            while True:
                try:
                    path = f"/children/{child_id}/wait"
                    answer = await self._send(path, body, _CLAIM_WAIT_SECONDS + _REQUEST_SECONDS)
                except (LeaseLostError, RunCancelledError) as exc:
                    raise self.stop("lost" if isinstance(exc, LeaseLostError) else "cancelled") from None
                run = Run.model_validate_json(answer)
                if run.state.finished:
                    return run
        finally:
            # The run continues at once, even when other runs use all slots. If it waited for a slot,
            # two parents could wait for each other.
            if current in self._waiting:
                self._waiting.remove(current)
                if not self._waiting:
                    self._worker.change_slots(-1)

    def _end_waits(self) -> None:
        """Cancel what the function left behind, for example the other calls of `asyncio.gather` after an error."""
        waiting, self._waiting = self._waiting, set()
        if waiting:
            self._worker.change_slots(-1)
        for task in waiting:
            task.cancel()

    async def publish(
        self, key: str, name: str, resource: str | None, payload: dict[str, Any], context: dict[str, Any]
    ) -> str:
        """Publish an event."""
        body = {
            "attempt": self.run.attempt,
            "key": key,
            "name": name,
            "resource": resource,
            "payload": payload,
            "context": context,
        }
        return EventResponse.model_validate_json(await self._send("/events", body)).id

    async def _send(self, path: str, body: Mapping[str, Any], seconds: float = _REQUEST_SECONDS) -> bytes:
        """Send a request, and repeat it while the lease is valid. Every request can be repeated safely."""
        first_failure: float | None = None
        while True:
            try:
                answer = await self._client.request(self._path + path, body, seconds)
                assert answer is not None
                return answer
            except ServerUnavailableError as exc:
                if time.monotonic() >= self._lease_ends:
                    raise LeaseLostError(f"The lease of run {self.run.id} ended: {exc}") from exc
                first_failure = first_failure or time.monotonic()
                if time.monotonic() - first_failure >= self._assignment.lease_seconds:
                    raise  # Reports succeed but this request does not, so repeating it does not help.
                await asyncio.sleep(_RETRY_SECONDS)

    # Execution

    async def execute(self, task: Task[Any, Any], resources: Any) -> None:  # noqa: ANN401
        """Confirm the run, execute the function and report the outcome."""
        if not await self._confirm():
            return
        reporter = asyncio.create_task(self._report_until_finished())
        self._function = asyncio.create_task(self._call(task, resources))
        if self._reason is not None:
            self._function.cancel()
        try:
            await asyncio.wait([self._function])
        finally:
            self._finished.set()
            self._changed.set()
            self._end_waits()
            await reporter
        if self._function.cancelled():
            # The cancellation arrived before the first line of the function.
            self._outcome = _cancelled(self._reason)
        elif (error := self._function.exception()) is not None:
            raise error
        await self._complete()

    async def _confirm(self) -> bool:
        """Tell the server that the code is about to execute. Return whether it may execute."""
        sent_at = time.monotonic()
        try:
            answer = await self._send("/report", {"attempt": self.run.attempt})
        except LeaseLostError:
            logger.info("Run %s was given to another worker or cancelled before it started", self.run.id)
            return False
        self._lease_ends = sent_at + self._assignment.lease_seconds
        if ReportResponse.model_validate_json(answer).cancel_requested:
            self._reason = "cancelled"
        return True

    async def _call(self, task: Task[Any, Any], resources: Any) -> None:  # noqa: ANN401
        context = RunContext(self, self.run, self._assignment.event, resources)
        limit = asyncio.timeout(self._assignment.timeout)
        try:
            inputs = task.parse(self.run.inputs)
            async with limit:
                result = await task.function(context, **inputs)
            self._outcome = {"outcome": "succeeded", "result": task.dump_result(result)}
        except asyncio.CancelledError as exc:
            self._outcome = _failure(exc) if self._reason is None else _cancelled(self._reason)
        except TimeoutError as exc:
            self._outcome = _failure(exc)
            if limit.expired():
                self._outcome["error"]["message"] = f"The task did not finish in {self._assignment.timeout} seconds"
        except (Exception, SystemExit) as exc:
            self._outcome = _failure(exc)

    def _take_report(self) -> dict[str, Any]:
        body: dict[str, Any] = {"attempt": self.run.attempt}
        if self._progress is not None:
            body["progress"] = self._progress.model_dump(mode="json")
            self._progress = None
        body["logs"] = []
        size = 0
        while self._logs and len(body["logs"]) < MAX_LOGS:
            size += len(self._logs[0].message.encode()) + 100
            if size > MAX_LOG_BYTES:
                break
            body["logs"].append(self._logs.pop(0).model_dump(mode="json"))
        return body

    async def _report_until_finished(self) -> None:
        try:
            await self._report_regularly()
        except Exception:
            # Without reports, the lease ends and another worker can receive the run.
            logger.exception("Run %s stops, because its reports failed", self.run.id)
            self.cancel("lost")

    async def _report_regularly(self) -> None:
        body: dict[str, Any] | None = None
        while not self._finished.is_set():
            if body is None and not self._logs:
                try:
                    async with asyncio.timeout(self._assignment.report_interval_seconds):
                        await self._changed.wait()
                except TimeoutError:
                    pass
                self._changed.clear()
                if self._finished.is_set():
                    return
            body = body or self._take_report()
            sent_at = time.monotonic()
            remaining = self._lease_ends - sent_at
            if remaining <= 0:
                # Another worker can have the run now.
                logger.warning("Run %s stops, because the server did not answer during its lease", self.run.id)
                self.cancel("lost")
                return
            try:
                answer = await self._client.request(self._path + "/report", body, min(remaining, _REQUEST_SECONDS))
            except ServerUnavailableError as exc:
                logger.warning("The report of run %s will be repeated: %s", self.run.id, exc)
                await self._pause(_RETRY_SECONDS)
                continue
            except InvalidInputError as exc:
                logger.warning("The server refused the progress and logs of run %s: %s", self.run.id, exc)
                if body.keys() == {"attempt"}:
                    raise
                body = {"attempt": self.run.attempt}  # The lease must be renewed all the same.
                continue
            except StafettError as exc:
                logger.warning("Run %s stops: %s", self.run.id, exc)
                self.cancel("lost")
                return
            body = None
            self._lease_ends = sent_at + self._assignment.lease_seconds
            assert answer is not None
            if ReportResponse.model_validate_json(answer).cancel_requested:
                self.cancel("cancelled")
            await self._pause(_MIN_REPORT_GAP_SECONDS)
        if body is not None and body.get("logs"):
            self._logs[:0] = [LogLine.model_validate(line) for line in body["logs"]]

    async def _pause(self, seconds: float) -> None:
        """Wait, but not longer than the function executes."""
        try:
            async with asyncio.timeout(seconds):
                await self._finished.wait()
        except TimeoutError:
            pass

    async def _complete(self) -> None:
        if self._reason == "lost" and self._outcome["outcome"] == "cancelled":
            return
        try:
            report = self._take_report()
            while self._logs:
                await self._send_without_error("/report", report)
                report = self._take_report()
            if await self._send_without_error("/complete", {**report, **self._outcome}):
                return
            # The progress and the logs must not decide the outcome.
            try:
                await self._send("/complete", {"attempt": self.run.attempt, **self._outcome})
            except InvalidInputError as exc:
                await self._send("/complete", {"attempt": self.run.attempt, **_failure(exc)})
        except StafettError as exc:
            logger.warning("The server did not accept the outcome of run %s: %s", self.run.id, exc)

    async def _send_without_error(self, path: str, body: Mapping[str, Any]) -> bool:
        """Send a request. Return False when the server refuses its data."""
        try:
            await self._send(path, body)
        except InvalidInputError as exc:
            logger.warning("The server refused data of run %s: %s", self.run.id, exc)
            return False
        return True


def _failure(exc: BaseException) -> dict[str, Any]:
    text = "".join(traceback.format_exception(exc))
    error = {
        "type": clean_text(type(exc).__name__, MAX_ERROR_TYPE_LENGTH),
        "message": clean_text(_message(exc), MAX_ERROR_LENGTH),
        "traceback": clean_text(text[-MAX_TRACEBACK_LENGTH:], MAX_TRACEBACK_LENGTH),
    }
    return {"outcome": "failed", "error": error}


def _message(exc: BaseException) -> str:
    try:
        return str(exc)
    except Exception:  # The error class is application code.
        return "The error has no readable message"


def _cancelled(reason: CancelReason | None) -> dict[str, Any]:
    return {"outcome": "returned" if reason == "returned" else "cancelled"}


class Worker:
    """Executes runs from some queues, a limited number at once."""

    def __init__(
        self,
        app: "TaskApp[Any]",
        http: httpx.AsyncClient,
        *,
        queues: Sequence[str | Queue],
        slots: int = 10,
        name: str | None = None,
        resources: Mapping[Any, Any] | None = None,
        start_child_in_session: "StartChildInSession | None" = None,
    ) -> None:
        if slots < 1:
            raise ConfigurationError("A worker needs at least one slot")
        self.id = new_id()
        self.name = name or socket.gethostname()
        self.client = WorkerClient(http)
        self.queues = queue_names(queues)
        if not self.queues:
            raise ConfigurationError("A worker needs at least one queue")
        self.tasks = {name: task for name, task in app.tasks.items() if task.options.queue in self.queues}
        self.slots = slots
        self._free = slots
        self._slots_changed = asyncio.Event()
        self._executions: dict[Execution, asyncio.Task[None]] = {}
        self._stopping = asyncio.Event()
        self.ready = asyncio.Event()
        """Set when the resources of the tasks are available."""
        self._given_resources = resources
        self.start_child_in_session = start_child_in_session
        used = {task.options.queue for task in self.tasks.values()}
        for queue in self.queues:
            if queue not in used:
                logger.warning("Worker %s serves the queue %r, but no declared task uses it", self.name, queue)

    def change_slots(self, change: int) -> None:
        """Free or use an execution slot."""
        self._free += change
        self._slots_changed.set()

    async def run(self, grace_seconds: float = 30) -> None:
        """Execute runs until `stop` is called, then finish or return them.

        Args:
            grace_seconds: How long runs can continue after `stop`. Later, they are cancelled and returned.
        """
        async with AsyncExitStack() as stack:
            resources: dict[int, Any] = {}
            for task in self.tasks.values():
                if id(task.app) in resources:
                    continue
                if self._given_resources is not None and task.app in self._given_resources:
                    resources[id(task.app)] = self._given_resources[task.app]
                else:
                    resources[id(task.app)] = await stack.enter_async_context(task.app.resources())
            logger.info("Worker %s receives runs from the queues: %s", self.name, ", ".join(self.queues))
            self.ready.set()
            claims = asyncio.create_task(self._claim_regularly(resources))
            stopping = asyncio.create_task(self._stopping.wait())
            try:
                await asyncio.wait([claims, stopping], return_when=asyncio.FIRST_COMPLETED)
            finally:
                # This part also runs when the worker itself is cancelled.
                await self._shut_down(claims, stopping, grace_seconds)
            if not claims.cancelled():
                claims.result()  # Raise the error that stopped the worker, for example a revoked token.

    def stop(self) -> None:
        """Stop asking for runs."""
        self._stopping.set()

    async def _shut_down(self, claims: asyncio.Task[None], stopping: asyncio.Task[bool], grace_seconds: float) -> None:
        stopping.cancel()
        try:
            await self.client.request("/stop", {"worker_id": self.id})
        except StafettError as exc:
            logger.info("The server does not know that the worker stops: %s", exc)
        claims.cancel()
        await asyncio.wait([claims])
        if self._executions and grace_seconds > 0:
            await asyncio.wait(self._executions.values(), timeout=grace_seconds)
        for execution in list(self._executions):
            execution.cancel("returned")
        if self._executions:
            await asyncio.wait(self._executions.values(), timeout=10)

    async def _claim_regularly(self, resources: Mapping[int, Any]) -> None:
        backoff = _RETRY_SECONDS
        body = {
            "worker_id": self.id,
            "name": self.name,
            "version": version("stafett"),
            "queues": self.queues,
            "tasks": sorted(self.tasks),
            "slots": self.slots,
            "wait": _CLAIM_WAIT_SECONDS,
        }
        while not self._stopping.is_set():
            while self._free <= 0:
                self._slots_changed.clear()
                await self._slots_changed.wait()
            sent_at = time.monotonic()
            try:
                answer = await self.client.request("/claim", body, _CLAIM_WAIT_SECONDS + _REQUEST_SECONDS)
                assignment = Assignment.model_validate_json(answer) if answer is not None else None
            except (ConfigurationError, PermissionDeniedError):
                raise  # Only a person can correct the token, the queues or the version.
            except Exception as exc:
                logger.warning("The worker received no work and tries again in %.0f s: %s", backoff, exc)
                await asyncio.sleep(backoff * random.uniform(0.5, 1))
                backoff = min(backoff * 2, _MAX_BACKOFF_SECONDS)
                continue
            backoff = _RETRY_SECONDS
            if assignment is None:
                # Without this pause, a server that is stopping would be asked again without end.
                if time.monotonic() - sent_at < _RETRY_SECONDS:
                    await asyncio.sleep(_RETRY_SECONDS)
                continue
            self._spawn(assignment, sent_at, resources)

    def _spawn(self, assignment: Assignment, claimed_at: float, resources: Mapping[int, Any]) -> None:
        task = self.tasks[assignment.run.task]
        execution = Execution(self, assignment, claimed_at)
        self.change_slots(-1)

        def finished(future: asyncio.Task[None]) -> None:
            del self._executions[execution]
            self.change_slots(+1)
            if not future.cancelled() and (error := future.exception()) is not None:
                logger.error("Run %s stopped with an internal error", assignment.run.id, exc_info=error)

        future = asyncio.create_task(execution.execute(task, resources[id(task.app)]), name=f"run-{assignment.run.id}")
        self._executions[execution] = future
        future.add_done_callback(finished)


class InProcessTransport(httpx.AsyncBaseTransport):
    """Sends requests to the ASGI application in the same process.

    A request continues when its caller is cancelled, as on a real server. Otherwise a cancelled task
    could interrupt a database transaction.
    """

    def __init__(self, app: Callable[..., Awaitable[None]]) -> None:
        self._transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        self._requests: set[asyncio.Task[httpx.Response]] = set()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        """Process one request."""
        task = asyncio.create_task(self._transport.handle_async_request(request))
        self._requests.add(task)
        task.add_done_callback(self._requests.discard)
        return await asyncio.shield(task)

    async def aclose(self) -> None:
        """Wait for the open requests."""
        if self._requests:
            await asyncio.wait(self._requests, timeout=_REQUEST_SECONDS)


class _TokenAuth(httpx.Auth):
    """Reads the token for each request, so that a replaced token is used at once."""

    def __init__(self, token: Callable[[], str]) -> None:
        self._token = token

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response]:
        """Add the token to a request."""
        request.headers["Authorization"] = f"Bearer {self._token()}"
        yield request


def http_client(server: str, token: str | Callable[[], str]) -> httpx.AsyncClient:
    """Return a client for a remote server."""
    url = urlsplit(server)
    if url.scheme not in ("http", "https") or not url.hostname:
        raise ConfigurationError(f"{server!r} is not an HTTP address")
    if url.scheme == "http" and url.hostname not in ("localhost", "127.0.0.1", "::1"):
        logger.warning("The connection to %s is not encrypted, so others can read the worker token", url.hostname)
    # Each waiting parent keeps one connection open.
    limits = httpx.Limits(max_connections=None, max_keepalive_connections=20)
    return httpx.AsyncClient(
        base_url=server.rstrip("/") + "/",
        headers={PROTOCOL_HEADER: str(PROTOCOL_VERSION)},
        auth=_TokenAuth((lambda: token) if isinstance(token, str) else token),
        limits=limits,
    )


def headers(authorization: str) -> dict[str, str]:
    """Return the headers of every worker request."""
    return {"Authorization": authorization, PROTOCOL_HEADER: str(PROTOCOL_VERSION)}
