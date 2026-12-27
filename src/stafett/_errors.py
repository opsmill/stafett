"""Exceptions that Stafett raises."""

from typing import Any


class StafettError(Exception):
    """Base class of every exception raised by Stafett."""


class ConfigurationError(StafettError):
    """The configuration is incomplete, or a plugin does not support it."""


class TaskDefinitionError(StafettError):
    """A task, trigger or schedule is declared incorrectly."""


class InvalidInputError(StafettError):
    """The inputs, the context or the result do not match the declaration."""


class NotFoundError(StafettError):
    """The requested run, event, trigger, schedule or task does not exist."""


class InvalidStateError(StafettError):
    """The operation is not possible in the current state of the run."""


class DuplicateKeyError(StafettError):
    """A task used the same key twice in one attempt."""


class PermissionDeniedError(StafettError):
    """The worker identity is not allowed to do this."""


class LeaseLostError(StafettError):
    """The attempt no longer has the right to execute the run."""


class RunCancelledError(StafettError):
    """The run was cancelled while it tried to start other work."""


class ChildRunError(StafettError):
    """A child run did not succeed."""

    def __init__(self, task: str, run_id: str, state: str, error: dict[str, Any] | None) -> None:
        self.task = task
        self.run_id = run_id
        self.state = state
        self.error = error
        detail = f": {error['type']}: {error['message']}" if error else ""
        super().__init__(f"Child run {run_id} of task {task!r} ended as {state}{detail}")
