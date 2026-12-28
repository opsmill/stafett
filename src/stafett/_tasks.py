"""Declaration of tasks, and validation of their inputs and results."""

import inspect
import json
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar, get_type_hints

from pydantic import PydanticUserError, TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError

from ._errors import ConfigurationError, InvalidInputError, TaskDefinitionError
from ._json import encode_json
from ._models import JSONData, WorkerLostRule

if TYPE_CHECKING:
    from ._app import TaskApp

P = ParamSpec("P")
T = TypeVar("T")

# Options of start, schedule, ctx.run and ctx.start. An input with one of these names would be ambiguous.
RESERVED_NAMES = frozenset(
    {
        "key",
        "session",
        "context",
        "priority",
        "at",
        "every",
        "cron",
        "timezone",
        "on_missed",
        "start_within",
        "task",
        "resource",
    }
)


_MAX_QUEUE_PRIORITY = 2**31 - 1  # The largest integer of the databases.


@dataclass(frozen=True, slots=True)
class Queue:
    """A queue and its priority. Create one with `TaskApp.queue`."""

    name: str
    priority: int = 0
    """A worker of several queues receives the runs of the queue with the highest number first."""

    def __post_init__(self) -> None:
        if not self.name or len(self.name) > 200:
            raise TaskDefinitionError("The name of a queue must have 1 to 200 characters")
        if abs(self.priority) > _MAX_QUEUE_PRIORITY:
            raise TaskDefinitionError(f"The priority of queue {self.name!r} is too large")


def queue_names(queues: Iterable[str | Queue]) -> list[str]:
    """Return the name of each queue once, in the given order."""
    if isinstance(queues, str | Queue):
        raise ConfigurationError(f"queues must be a list, for example [{queues!r}]")
    return list(dict.fromkeys(queue.name if isinstance(queue, Queue) else queue for queue in queues))


@dataclass(frozen=True, slots=True)
class TaskOptions:
    """Execution options of a task."""

    queue: str = "default"
    timeout: float | None = None
    retries: int = 0
    retry_delay: float = 0
    on_worker_lost: WorkerLostRule = "fail"
    concurrency: int | None = None
    concurrency_key: str | None = None
    priority: int = 0

    def __post_init__(self) -> None:
        if self.on_worker_lost not in ("fail", "retry", "wait_for_operator"):
            raise TaskDefinitionError(f"Unknown on_worker_lost rule {self.on_worker_lost!r}")
        if self.timeout is not None and self.timeout <= 0:
            raise TaskDefinitionError("timeout must be positive")
        if self.retries < 0 or self.retry_delay < 0:
            raise TaskDefinitionError("retries and retry_delay cannot be negative")
        if self.concurrency is not None and self.concurrency < 1:
            raise TaskDefinitionError("concurrency must be at least 1")


class Task(Generic[P, T]):
    """An async function that Stafett can run. Create one with `TaskApp.task`."""

    def __init__(self, function: Callable[..., Awaitable[T]], name: str, options: TaskOptions, app: "TaskApp") -> None:
        if not inspect.iscoroutinefunction(function):
            raise TaskDefinitionError(f"Task {name!r} must be an async function")
        self.function = function
        self.name = name
        self.options = options
        self.app = app
        self.__doc__ = function.__doc__

        parameters = list(inspect.signature(function).parameters.values())
        if not parameters or parameters[0].kind not in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        ):
            raise TaskDefinitionError(f"The first parameter of task {name!r} must be the RunContext")
        try:
            hints = get_type_hints(function, include_extras=True)
        except NameError as exc:
            raise TaskDefinitionError(f"An annotation of task {name!r} cannot be resolved: {exc}") from exc

        self._signature = inspect.Signature(parameters[1:])
        self._inputs: dict[str, TypeAdapter[Any]] = {}
        for parameter in parameters[1:]:
            if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                raise TaskDefinitionError(f"Task {name!r} cannot use *args or **kwargs")
            if parameter.kind is inspect.Parameter.POSITIONAL_ONLY:
                raise TaskDefinitionError(f"Task {name!r} cannot use positional-only inputs")
            if parameter.name in RESERVED_NAMES:
                raise TaskDefinitionError(
                    f"Task {name!r} cannot have an input named {parameter.name!r}, because it is an option of Stafett"
                )
            if parameter.name not in hints:
                raise TaskDefinitionError(f"Input {parameter.name!r} of task {name!r} needs a type annotation")
            self._inputs[parameter.name] = self._adapter(hints[parameter.name])
        self._result = self._adapter(hints.get("return", object))

        if options.concurrency_key is not None and options.concurrency_key not in self._inputs:
            raise TaskDefinitionError(f"concurrency_key {options.concurrency_key!r} is not an input of task {name!r}")

    def __repr__(self) -> str:
        return f"<Task {self.name!r}>"

    def __call__(self, *args: object, **kwargs: object) -> Awaitable[T]:
        """Call the function directly, without Stafett."""
        return self.function(*args, **kwargs)

    def _adapter(self, annotation: type[Any]) -> TypeAdapter[Any]:
        try:
            adapter = TypeAdapter[Any](annotation)
        except PydanticUserError as exc:
            raise TaskDefinitionError(f"Task {self.name!r} has an annotation that cannot be validated: {exc}") from exc
        try:
            schema = json.dumps(adapter.json_schema())
        except (PydanticUserError, TypeError, ValueError):
            return adapter  # Not every valid type has a JSON schema.
        if '"format": "password"' in schema:
            # Pydantic writes asterisks instead of the secret, so the task would receive a wrong value.
            raise TaskDefinitionError(f"Task {self.name!r} has a secret input or result. Runs are saved as plain text")
        return adapter

    @staticmethod
    def _dump(adapter: TypeAdapter[Any], value: object) -> JSONData:
        # With these options, the JSON data can be validated again into the same value.
        return adapter.dump_python(adapter.validate_python(value), mode="json", by_alias=True, round_trip=True)

    def bind(self, args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> dict[str, Any]:
        """Validate the arguments of a call and return them as JSON data."""
        try:
            bound = self._signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise InvalidInputError(f"Task {self.name!r}: {exc}") from exc
        bound.apply_defaults()
        values: dict[str, Any] = {}
        for name, value in bound.arguments.items():
            try:
                values[name] = self._dump(self._inputs[name], value)
            except (ValidationError, PydanticSerializationError) as exc:
                raise InvalidInputError(f"Input {name!r} of task {self.name!r} is invalid: {exc}") from exc
        return values

    def parse(self, inputs: Mapping[str, Any]) -> dict[str, Any]:
        """Convert stored JSON data into the arguments of the function."""
        try:
            bound = self._signature.bind(**inputs)
        except TypeError as exc:
            raise InvalidInputError(f"Task {self.name!r}: {exc}") from exc
        bound.apply_defaults()
        values: dict[str, Any] = {}
        for name, value in bound.arguments.items():
            try:
                # JSON has no dates or UUIDs, so the text is validated in JSON mode.
                values[name] = self._inputs[name].validate_json(json.dumps(value)) if name in inputs else value
            except ValidationError as exc:
                raise InvalidInputError(f"Input {name!r} of task {self.name!r} is invalid: {exc}") from exc
        return values

    def bind_json(self, inputs: Mapping[str, Any]) -> dict[str, Any]:
        """Validate inputs that arrive as JSON data, and return them as JSON data with the defaults."""
        return self.bind((), self.parse(inputs))

    def dump_result(self, value: object) -> JSONData:
        """Validate a result and return it as JSON data."""
        try:
            data = self._dump(self._result, value)
            encode_json("The result", data)
            return data
        except (ValidationError, PydanticSerializationError, ValueError, TypeError) as exc:
            raise InvalidInputError(f"The result of task {self.name!r} is invalid: {exc}") from exc

    def parse_result(self, value: JSONData) -> T:
        """Convert a stored JSON result into the declared type."""
        try:
            return self._result.validate_json(json.dumps(value))
        except ValidationError as exc:
            raise InvalidInputError(f"The recorded result of task {self.name!r} is invalid: {exc}") from exc

    def concurrency_slot(self, inputs: Mapping[str, Any]) -> tuple[str | None, int | None]:
        """Return the name of the concurrency limit that applies to these inputs, and its value."""
        options = self.options
        if options.concurrency_key is not None:
            value = json.dumps(inputs[options.concurrency_key], sort_keys=True)
            return f"{self.name}:{value}", options.concurrency or 1
        if options.concurrency is not None:
            return self.name, options.concurrency
        return None, None
