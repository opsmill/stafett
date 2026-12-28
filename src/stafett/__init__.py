"""Async tasks, events and schedules for any Python application."""

from importlib.metadata import version

from ._app import TaskApp
from ._context import ChildRun, RunContext
from ._errors import (
    ChildRunError,
    ConfigurationError,
    DuplicateKeyError,
    InvalidInputError,
    InvalidStateError,
    LeaseLostError,
    NotFoundError,
    PermissionDeniedError,
    RunCancelledError,
    StafettError,
    TaskDefinitionError,
)
from ._models import (
    Attempt,
    Event,
    EventDetail,
    LogRecord,
    Progress,
    QueueStatistics,
    Run,
    RunError,
    RunState,
    RunTree,
    RunUpdate,
    Schedule,
    Settings,
    Trigger,
    TriggerMatch,
    WorkerInfo,
)
from ._rules import from_event, on_event
from ._server import AccessRequest
from ._tasks import Queue, Task

__version__ = version("stafett")

__all__ = [
    "AccessRequest",
    "Attempt",
    "ChildRun",
    "ChildRunError",
    "ConfigurationError",
    "DuplicateKeyError",
    "Event",
    "EventDetail",
    "InvalidInputError",
    "InvalidStateError",
    "LeaseLostError",
    "LogRecord",
    "NotFoundError",
    "PermissionDeniedError",
    "Progress",
    "Queue",
    "QueueStatistics",
    "Run",
    "RunCancelledError",
    "RunContext",
    "RunError",
    "RunState",
    "RunTree",
    "RunUpdate",
    "Schedule",
    "Settings",
    "StafettError",
    "Task",
    "TaskApp",
    "TaskDefinitionError",
    "Trigger",
    "TriggerMatch",
    "WorkerInfo",
    "__version__",
    "from_event",
    "on_event",
]
