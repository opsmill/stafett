"""The HTTP API for workers and for users."""

import asyncio
import inspect
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError
from sqlalchemy.exc import DataError, IntegrityError, SQLAlchemyError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Mount, Route

from ._errors import (
    InvalidInputError,
    InvalidStateError,
    LeaseLostError,
    NotFoundError,
    PermissionDeniedError,
    RunCancelledError,
    StafettError,
)
from ._models import Resolution, Run, RunState
from ._protocol import (
    PROTOCOL_HEADER,
    PROTOCOL_VERSION,
    ChildRequest,
    ChildWaitRequest,
    ClaimRequest,
    CompleteRequest,
    EventRequest,
    EventResponse,
    ReportRequest,
    ReportResponse,
    StopRequest,
)
from ._server import AccessRequest, Action, Server
from .plugins import WorkerIdentity

logger = logging.getLogger(__name__)

M = TypeVar("M", bound=BaseModel)
Handler = Callable[[Server, Request], Awaitable[Response]]

_BODY_OVERHEAD_BYTES = 6_000_000  # room for the logs and the error of a run
_MAX_SCANNED_RUNS = 1_000
_FOLLOW_SECONDS = 60
NEXT_HEADER = "Stafett-Next"
"""Header with the value of `before` for the next page of runs. A page can be short although others follow."""


class ApiError(Exception):
    """An error with its HTTP status."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


_STATUS: list[tuple[type[StafettError], int, str]] = [
    (NotFoundError, 404, "not_found"),
    (LeaseLostError, 409, "lease_lost"),
    (RunCancelledError, 409, "cancelled"),
    (InvalidStateError, 409, "invalid_state"),
    (PermissionDeniedError, 403, "forbidden"),
    (InvalidInputError, 422, "invalid"),
]


def _error(status: int, code: str, message: str) -> Response:
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status)


def _model(value: BaseModel) -> Response:
    return Response(value.model_dump_json(), media_type="application/json")


def _models(values: list[Any]) -> Response:
    return JSONResponse([value.model_dump(mode="json") for value in values])


async def _body(server: Server, request: Request, model: type[M]) -> M:
    limit = server.settings.max_payload_bytes * 2 + _BODY_OVERHEAD_BYTES
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise ApiError(413, "too_large", f"The request is larger than {limit} bytes")
        chunks.append(chunk)
    return model.model_validate_json(b"".join(chunks) or b"{}")


class Api:
    """The ASGI application that an application mounts."""

    def __init__(self, get_server: Callable[[], Server | None]) -> None:
        self._get_server = get_server
        worker_routes = [
            self._worker_route("/claim", _claim),
            self._worker_route("/stop", _stop),
            self._worker_route("/runs/{run_id}/report", _report),
            self._worker_route("/runs/{run_id}/complete", _complete),
            self._worker_route("/runs/{run_id}/children", _start_child),
            self._worker_route("/runs/{run_id}/children/{child_id}/wait", _wait_for_child),
            self._worker_route("/runs/{run_id}/events", _publish_event),
        ]
        user_routes = [
            self._user_route("GET", "/runs", _list_runs),
            self._user_route("POST", "/runs", _start_run),
            self._user_route("GET", "/runs/{run_id}", _get_run),
            self._user_route("GET", "/runs/{run_id}/tree", _get_tree),
            self._user_route("GET", "/runs/{run_id}/logs", _get_logs),
            self._user_route("GET", "/runs/{run_id}/attempts", _get_attempts),
            self._user_route("GET", "/runs/{run_id}/follow", _follow),
            self._user_route("POST", "/runs/{run_id}/cancel", _cancel),
            self._user_route("POST", "/runs/{run_id}/resolve", _resolve),
            self._user_route("GET", "/events", _list_events),
            self._user_route("GET", "/events/{event_id}", _get_event),
            self._user_route("GET", "/schedules", _list_schedules),
            self._user_route("PATCH", "/schedules/{schedule_id}", _update_schedule),
            self._user_route("DELETE", "/schedules/{schedule_id}", _delete_schedule),
            self._user_route("GET", "/triggers", _list_triggers),
            self._user_route("PATCH", "/triggers/{name}", _update_trigger),
            self._user_route("GET", "/workers", _list_workers),
            self._user_route("GET", "/queues", _queue_statistics),
        ]
        self.app = Starlette(
            routes=[Mount("/worker/v1", routes=worker_routes), Mount("/api/v1", routes=user_routes)],
        )

    def _worker_route(
        self, path: str, handler: Callable[[Server, Request, WorkerIdentity], Awaitable[Response]]
    ) -> Route:
        async def endpoint(request: Request) -> Response:
            async def handle(server: Server, request: Request) -> Response:
                version = request.headers.get(PROTOCOL_HEADER)
                if version != str(PROTOCOL_VERSION):
                    message = f"The worker uses API version {version}, but the server supports {PROTOCOL_VERSION}"
                    raise ApiError(426, "incompatible", message)
                identity = await server.authenticate_worker(request.headers)
                if identity is None:
                    raise ApiError(401, "unauthenticated", "The worker credentials are missing or not valid")
                return await handler(server, request, identity)

            return await self._handle(request, handle)

        return Route(path, endpoint, methods=["POST"])

    def _user_route(self, method: str, path: str, handler: Handler) -> Route:
        async def endpoint(request: Request) -> Response:
            async def handle(server: Server, request: Request) -> Response:
                content_type = request.headers.get("content-type", "").partition(";")[0].strip()
                if method != "GET" and content_type != "application/json":
                    # A form on another website can send the cookies of the user, but not this content type.
                    raise ApiError(415, "unsupported_media_type", "The content type must be application/json")
                return await handler(server, request)

            return await self._handle(request, handle)

        return Route(path, endpoint, methods=[method])

    async def _handle(self, request: Request, handler: Handler) -> Response:
        server = self._get_server()
        if server is None or not server.is_running:
            return _error(503, "not_running", "The application has not started Stafett with TaskApp.running()")
        try:
            return await handler(server, request)
        except ApiError as exc:
            return _error(exc.status, exc.code, str(exc))
        except ValidationError as exc:
            return _error(422, "invalid", str(exc))
        except StafettError as exc:
            for kind, status, code in _STATUS:
                if isinstance(exc, kind):
                    return _error(status, code, str(exc))
            raise
        except (DataError, IntegrityError) as exc:
            logger.warning("The database refused the data of a request: %s", exc)
            return _error(422, "invalid", "The database refused the data")
        except (SQLAlchemyError, OSError) as exc:
            # A database that does not accept connections raises OSError, not an error of SQLAlchemy.
            logger.warning("The database did not process a request: %s: %s", type(exc).__name__, exc)
            return _error(503, "database", "The database is not available")
        except Exception:
            logger.exception("A request to %s failed", request.url.path)
            return _error(500, "internal", "The server could not process the request")


# Worker API


@asynccontextmanager
async def _disconnection(request: Request) -> AsyncGenerator[Callable[[], bool]]:
    """Yield a function that returns whether the client closed the connection. The body must be read before.

    `Request.is_disconnected` never returns True when the application uses an HTTP middleware of Starlette.
    """

    async def wait() -> None:
        while (await request.receive())["type"] != "http.disconnect":
            pass

    task = asyncio.create_task(wait())
    try:
        yield task.done
    finally:
        task.cancel()
        await asyncio.wait([task])


async def _claim(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, ClaimRequest)

    async with _disconnection(request) as disconnected:

        async def may_continue() -> bool:
            return not disconnected() and await server.authenticate_worker(request.headers) is not None

        assignment = await server.claim(identity, body, may_continue)
    return Response(status_code=204) if assignment is None else _model(assignment)


async def _stop(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, StopRequest)
    await server.stop_worker(identity, body.worker_id)
    return JSONResponse({})


async def _report(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, ReportRequest)
    cancel = await server.engine.report(
        identity,
        request.path_params["run_id"],
        body.attempt,
        body.progress,
        [log.model_dump() for log in body.logs],
        body.checkpoint,
    )
    return _model(ReportResponse(cancel_requested=cancel))


async def _complete(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, CompleteRequest)
    await server.engine.complete(
        identity,
        request.path_params["run_id"],
        body.attempt,
        body.outcome,
        result=body.result,
        error=body.error.model_dump() if body.error else None,
        progress=body.progress,
        logs=[log.model_dump() for log in body.logs],
    )
    return JSONResponse({})


async def _start_child(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, ChildRequest)
    start_within = None if body.start_within_seconds is None else timedelta(seconds=body.start_within_seconds)
    child = await server.engine.start_child(
        identity, request.path_params["run_id"], body.attempt, body.key, body.task, body.inputs, start_within
    )
    return _model(child)


async def _wait_for_child(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, ChildWaitRequest)
    run_id, child_id = request.path_params["run_id"], request.path_params["child_id"]
    async with _disconnection(request) as disconnected:
        child = await server.wait_for_child(identity, run_id, body.attempt, child_id, body.wait, disconnected)
    return _model(child)


async def _publish_event(server: Server, request: Request, identity: WorkerIdentity) -> Response:
    body = await _body(server, request, EventRequest)
    event_id = await server.engine.publish_from_run(
        identity,
        request.path_params["run_id"],
        body.attempt,
        key=body.key,
        name=body.name,
        resource=body.resource,
        payload=body.payload,
        context=body.context,
    )
    return _model(EventResponse(id=event_id))


# User API


class _Body(BaseModel):
    model_config = ConfigDict(extra="forbid")


class StartRunBody(_Body):
    """Body of a request that starts a run."""

    task: str
    inputs: dict[str, Any] = Field(default_factory=dict)
    key: str | None = None


class ResolveBody(_Body):
    """Body of a request that resolves a blocked run."""

    outcome: Resolution
    result: Any = None


class EnabledBody(_Body):
    """Body of a request that enables or disables a schedule or a trigger."""

    enabled: bool


_Limit = TypeAdapter(Annotated[int, Field(ge=1, le=500)])


async def _allowed(
    server: Server, request: Request, action: Action, *, task: str | None = None, run: Run | None = None
) -> bool:
    if server.authorize is None:
        return False
    answer = server.authorize(AccessRequest(request, action, task=run.task if run else task, run=run))
    if inspect.isawaitable(answer):
        answer = await answer
    return answer is True


async def _require(
    server: Server, request: Request, action: Action, *, task: str | None = None, run: Run | None = None
) -> None:
    if not await _allowed(server, request, action, task=task, run=run):
        raise PermissionDeniedError(f"You may not {action} this")


def _check_authorize(server: Server) -> None:
    if server.authorize is None:
        raise PermissionDeniedError("The application has not configured who may use runs")


async def _run_for(server: Server, request: Request, action: Action) -> Run:
    _check_authorize(server)
    run = await server.engine.get_run(request.path_params["run_id"])
    await _require(server, request, action, run=run)
    return run


def _time(value: str | None) -> datetime | None:
    if value is None:
        return None
    time = TypeAdapter(datetime).validate_python(value)
    if time.tzinfo is None:
        raise InvalidInputError("A time needs a time zone")
    return time


def _limit(query: Mapping[str, str]) -> int:
    return _Limit.validate_python(query.get("limit", 100))


async def _list_runs(server: Server, request: Request) -> Response:
    query = request.query_params
    _check_authorize(server)
    limit = _limit(query)
    page_size = max(limit, 100)
    scanned = 0
    more = True
    before = query.get("before")
    visible: list[Run] = []
    # Runs that the user may not view must not shorten the page, or the user cannot reach the next one.
    while more and len(visible) < limit and scanned < _MAX_SCANNED_RUNS:
        page = await server.engine.list_runs(
            task=query.get("task"),
            state=RunState(query["state"]) if query.get("state") in list(RunState) else _no_state(query.get("state")),
            resource=query.get("resource"),
            event_id=query.get("event_id"),
            schedule_id=query.get("schedule_id"),
            context={
                name.removeprefix("context."): value for name, value in query.items() if name.startswith("context.")
            },
            created_after=_time(query.get("created_after")),
            created_before=_time(query.get("created_before")),
            top_level=query.get("top_level") == "true",
            limit=page_size,
            before=before,
        )
        scanned += len(page)
        visible += [run for run in page if await _allowed(server, request, "view", run=run)]
        more = len(page) == page_size
        before = page[-1].id if page else before
    response = _models(visible[:limit])
    if len(visible) > limit:
        response.headers[NEXT_HEADER] = visible[limit - 1].id
    elif more and before is not None:
        response.headers[NEXT_HEADER] = before
    return response


def _no_state(value: str | None) -> None:
    if value is not None:
        raise InvalidInputError(f"Unknown state {value!r}")


async def _start_run(server: Server, request: Request) -> Response:
    body = await _body(server, request, StartRunBody)
    await _require(server, request, "start", task=body.task)
    task = server.engine.task(body.task)
    run = await server.engine.start(task, task.bind_json(body.inputs), key=body.key)
    if body.key is not None:
        # The key can identify a run that another user started.
        await _require(server, request, "view", run=run)
    return _model(run)


async def _get_run(server: Server, request: Request) -> Response:
    return _model(await _run_for(server, request, "view"))


async def _get_tree(server: Server, request: Request) -> Response:
    run = await _run_for(server, request, "view")
    return _model(await server.engine.get_tree(run.id))


async def _get_logs(server: Server, request: Request) -> Response:
    run = await _run_for(server, request, "view")
    after = TypeAdapter(int).validate_python(request.query_params.get("after", 0))
    return _models(await server.engine.get_logs(run.id, after=after))


async def _get_attempts(server: Server, request: Request) -> Response:
    run = await _run_for(server, request, "view")
    return _models(await server.engine.get_attempts(run.id))


async def _follow(server: Server, request: Request) -> Response:
    run = await _run_for(server, request, "view")
    # A browser sends this header when it reconnects, and must not receive the same logs again.
    last_event = request.headers.get("last-event-id", "")
    after = int(last_event) if last_event.isascii() and last_event.isdigit() and len(last_event) < 19 else 0

    async def updates() -> AsyncGenerator[str]:
        stream = server.follow(run.id, after)
        last_log = after
        try:
            # A stream without end would prevent the web server from stopping. The browser reconnects.
            async with asyncio.timeout(_FOLLOW_SECONDS):
                async for update in stream:
                    last_log = update.logs[-1].id if update.logs else last_log
                    yield f"id: {last_log}\nevent: update\ndata: {update.model_dump_json()}\n\n"
            yield "event: end\ndata: {}\n\n"
        except TimeoutError:
            yield ": reconnect\n\n"
        finally:
            await stream.aclose()

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    return StreamingResponse(updates(), media_type="text/event-stream", headers=headers)


async def _cancel(server: Server, request: Request) -> Response:
    run = await _run_for(server, request, "cancel")
    return _model(await server.engine.cancel(run.id))


async def _resolve(server: Server, request: Request) -> Response:
    run = await _run_for(server, request, "resolve")
    body = await _body(server, request, ResolveBody)
    return _model(await server.engine.resolve(run.id, body.outcome, body.result))


async def _list_events(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    query = request.query_params
    events = await server.engine.list_events(
        name=query.get("name"), resource=query.get("resource"), limit=_limit(query), before=query.get("before")
    )
    return _models(events)


async def _get_event(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    return _model(await server.engine.get_event(request.path_params["event_id"]))


async def _list_schedules(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    return _models(await server.engine.list_schedules())


async def _update_schedule(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    body = await _body(server, request, EnabledBody)
    return _model(await server.engine.update_schedule(request.path_params["schedule_id"], enabled=body.enabled))


async def _delete_schedule(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    await server.engine.delete_schedule(request.path_params["schedule_id"])
    return Response(status_code=204)


async def _list_triggers(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    return _models(await server.engine.list_triggers())


async def _update_trigger(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    body = await _body(server, request, EnabledBody)
    return _model(await server.engine.update_trigger(request.path_params["name"], enabled=body.enabled))


async def _list_workers(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    return _models(await server.engine.list_workers())


async def _queue_statistics(server: Server, request: Request) -> Response:
    await _require(server, request, "manage")
    return _models(await server.engine.queue_statistics())
