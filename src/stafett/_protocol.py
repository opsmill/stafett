"""Messages of the worker API, version 1."""

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from ._models import Event, LogLevel, Progress, Run

PROTOCOL_VERSION = 1
PROTOCOL_HEADER = "Stafett-Protocol"
MAX_WAIT_SECONDS = 30
MAX_LOGS = 500
MAX_LOG_LENGTH = 10_000
MAX_LOG_BYTES = 4_000_000
MAX_ERROR_TYPE_LENGTH = 500
MAX_ERROR_LENGTH = 10_000
MAX_TRACEBACK_LENGTH = 20_000

Name = Annotated[str, Field(min_length=1, max_length=200)]
Key = Annotated[str, Field(min_length=1, max_length=500)]
Text = Annotated[str, AfterValidator(lambda text: text.replace("\0", ""))]
Wait = Annotated[float, Field(ge=0, le=MAX_WAIT_SECONDS)]


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class LogLine(_Request):
    """One log line that a task wrote."""

    time: datetime
    level: LogLevel = "info"
    message: Annotated[Text, Field(max_length=MAX_LOG_LENGTH)]


class ClaimRequest(_Request):
    """A worker asks for a run."""

    worker_id: Annotated[str, Field(min_length=1, max_length=36)]
    name: Name
    version: Annotated[str, Field(max_length=50)] = ""
    queues: Annotated[list[Name], Field(min_length=1, max_length=100)]
    tasks: Annotated[list[Name], Field(max_length=1000)]
    slots: int = Field(ge=1)
    wait: Wait = 0


class ReportRequest(_Request):
    """A worker confirms a run, renews its lease and reports progress."""

    attempt: int
    progress: Progress | None = None
    checkpoint: dict[str, Any] | None = None
    logs: Annotated[list[LogLine], Field(max_length=MAX_LOGS)] = Field(default_factory=list)


class ReportResponse(BaseModel):
    """Whether the worker must cancel the run."""

    cancel_requested: bool


class TaskError(_Request):
    """Why the function of a task failed."""

    type: Annotated[Text, Field(max_length=MAX_ERROR_TYPE_LENGTH)]
    message: Annotated[Text, Field(max_length=MAX_ERROR_LENGTH)]
    traceback: Annotated[Text, Field(max_length=MAX_TRACEBACK_LENGTH)] | None = None


class CompleteRequest(ReportRequest):
    """A worker reports how an attempt ended."""

    outcome: Literal["succeeded", "failed", "cancelled", "returned"]
    result: Any = None
    error: TaskError | None = None


class ChildRequest(_Request):
    """A task starts a child."""

    attempt: int
    key: Key
    task: Name
    inputs: dict[str, Any]
    start_within_seconds: Annotated[float, Field(gt=0)] | None = None


class ChildWaitRequest(_Request):
    """A task waits for a child."""

    attempt: int
    wait: Wait = 0


class EventRequest(_Request):
    """A task publishes an event."""

    attempt: int
    key: Key
    name: Name
    resource: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    context: dict[str, Any] = Field(default_factory=dict)


class EventResponse(BaseModel):
    """Identifier of the published event."""

    id: str


class StopRequest(_Request):
    """A worker stops."""

    worker_id: str


class Assignment(BaseModel):
    """What a worker receives when it claims a run."""

    run: Run
    timeout: float | None
    lease_seconds: float
    report_interval_seconds: float
    max_payload_bytes: int = 1_000_000
    event: Event | None
