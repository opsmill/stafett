"""What a task function receives."""

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar

from ._errors import ChildRunError, DuplicateKeyError, LeaseLostError, RunCancelledError
from ._json import clean_text, encode_json
from ._models import Event, LogLevel, Progress, Run, RunState, utc_now
from ._protocol import MAX_LOG_LENGTH, LogLine
from ._tasks import Task

if TYPE_CHECKING:
    from ._engine import Session
    from ._worker import Execution

P = ParamSpec("P")
T = TypeVar("T")
ResourcesT = TypeVar("ResourcesT")


class ChildRun(Generic[T]):
    """A child that a task started. The task can wait for it later."""

    def __init__(self, execution: "Execution", task: Task[Any, T], run: Run) -> None:
        self._execution = execution
        self._task = task
        self.id = run.id
        """Identifier of the child run."""

    async def result(self) -> T:
        """Wait for the child and return its result.

        Raises:
            ChildRunError: The child failed or was cancelled.
        """
        run = await self._execution.wait_for_child(self.id)
        if run.state is not RunState.SUCCEEDED:
            error = run.error.model_dump() if run.error else None
            raise ChildRunError(run.task, run.id, run.state.value, error)
        return self._task.parse_result(run.result)


class RunContext(Generic[ResourcesT]):
    """Information about the current run, and what a task can do while it executes."""

    def __init__(self, execution: "Execution", run: Run, event: Event | None, resources: ResourcesT) -> None:
        self._execution = execution
        self._keys: set[tuple[str, str]] = set()
        self._progress = run.progress
        self.run_id: str = run.id
        """Identifier of the run. It stays the same when the run is executed again."""
        self.attempt: int = run.attempt
        """Number of this attempt. A value above 1 means that an earlier attempt can have done part of the work."""
        self.checkpoint: Mapping[str, Any] | None = run.checkpoint
        """What an earlier attempt saved last with `save_checkpoint`, or None."""
        self.context: Mapping[str, Any] = run.context
        """Context of the event or of the request that started the run. Children inherit it."""
        self.event: Event | None = event
        """The event that started the run, if any."""
        self.resources: ResourcesT = resources
        """What the lifespan of the TaskApp yielded, for example clients and settings."""

    def progress(
        self,
        percent: float | None = None,
        message: str | None = None,
        *,
        step: str | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> None:
        """Report progress. A value that is not given keeps its previous value."""
        previous = self._progress
        progress = Progress(
            percent=previous.percent if percent is None else percent,
            message=previous.message if message is None else clean_text(message, MAX_LOG_LENGTH),
            step=previous.step if step is None else step,
            data=previous.data if data is None else dict(data),
        )
        # An error must appear here and not when the worker sends the next report.
        encode_json("The progress", progress.model_dump(), self._execution.max_payload_bytes)
        self._progress = progress
        self._execution.report_progress(progress)

    async def save_checkpoint(self, data: Mapping[str, Any]) -> None:
        """Save data for the next attempt, and return when the server has saved it.

        Call it before an action that must not happen twice, for example with the name of the object that the
        action creates. When the run is executed again, `checkpoint` contains the data. Each call replaces the
        previous data. Do not save secrets, because a checkpoint is stored as plain text.
        """
        saved = dict(data)
        encode_json("The checkpoint", saved, self._execution.max_payload_bytes)
        await self._guard(self._execution.save_checkpoint(saved))
        self.checkpoint = saved

    def log(self, message: str, level: LogLevel = "info") -> None:
        """Add a line to the logs of the run. Do not log secrets, because logs are stored as plain text."""
        time: datetime = utc_now()
        self._execution.report_log(LogLine(time=time, level=level, message=clean_text(message, MAX_LOG_LENGTH)))

    async def start(
        self,
        task: Task[P, T],
        *args: Any,  # noqa: ANN401
        key: str | None = None,
        start_within: timedelta | None = None,
        session: "Session | None" = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> ChildRun[T]:
        """Start a child run and continue without waiting.

        Args:
            task: The task to start.
            *args: Its inputs.
            key: Identifies the child when this run is executed again. The default is the name of the task.
            start_within: The child fails when no worker starts it in this time.
            session: The application's SQLAlchemy session or connection. The child then exists only if the
                transaction of this session is committed. Commit it before you wait for the result. Only a
                worker inside the application process can use it.
            **kwargs: Its inputs.
        """
        key = self._use_key("child", key or task.name)
        inputs = task.bind(args, kwargs)
        run = await self._guard(self._execution.start_child(key, task.name, inputs, start_within, session))
        return ChildRun(self._execution, task, run)

    async def run(
        self,
        task: Task[P, T],
        *args: Any,  # noqa: ANN401
        key: str | None = None,
        start_within: timedelta | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> T:
        """Start a child run, wait for it and return its result. It accepts the options of `start`.

        While it waits, this run does not use an execution slot of its worker.

        Raises:
            ChildRunError: The child failed or was cancelled.
        """
        return await (await self.start(task, *args, key=key, start_within=start_within, **kwargs)).result()

    async def publish(
        self,
        name: str,
        resource: str | None = None,
        payload: Mapping[str, Any] | None = None,
        *,
        context: Mapping[str, Any] | None = None,
        key: str | None = None,
    ) -> str:
        """Publish an event once, even when this run is executed again. Return its identifier.

        Args:
            name: Name of the event.
            resource: What the event is about.
            payload: Data of the event.
            context: Fields to add to the context of this run.
            key: Identifies the event when this run is executed again. The default is its name and resource.
        """
        key = self._use_key("event", key or (name if resource is None else f"{name}:{resource}"))
        return await self._guard(self._execution.publish(key, name, resource, dict(payload or {}), dict(context or {})))

    def _use_key(self, kind: str, key: str) -> str:
        if (kind, key) in self._keys:
            raise DuplicateKeyError(
                f"This attempt already used the key {key!r} for another {kind}. Give each one its own key"
            )
        self._keys.add((kind, key))
        return key

    async def _guard(self, operation: Any) -> Any:  # noqa: ANN401
        try:
            return await operation
        except LeaseLostError:
            raise self._execution.stop("lost") from None
        except RunCancelledError:
            raise self._execution.stop("cancelled") from None
