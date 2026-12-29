"""Records that the Python API and the HTTP API return."""

import os
import time
import uuid
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Literal, TypeAlias

from pydantic import BaseModel, ConfigDict, Field, model_validator

JSONData: TypeAlias = Any
"""Data that JSON can represent. Python has no exact type for it."""

WorkerLostRule = Literal["fail", "retry", "wait_for_operator"]
MissedRule = Literal["skip", "run_once"]
Resolution = Literal["retry", "failed", "succeeded"]
LogLevel = Literal["debug", "info", "warning", "error"]
FailureReason = Literal["error", "worker_lost", "operator", "not_started"]
"""Why a run failed. Only `error` allows a parent that runs again to repeat the child."""


def new_id() -> str:
    """Return a UUID version 7 as text, so that identifiers increase with time."""
    milliseconds = time.time_ns() // 1_000_000
    value = (milliseconds << 80) | int.from_bytes(os.urandom(10))
    value = (value & ~(0xF << 76)) | (0x7 << 76)
    value = (value & ~(0x3 << 62)) | (0x2 << 62)
    return str(uuid.UUID(int=value))


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


class RunState(StrEnum):
    """State of a run."""

    PENDING = "pending"
    RUNNING = "running"
    BLOCKED = "blocked"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def finished(self) -> bool:
        """Whether this state is final."""
        return self in FINISHED_STATES


FINISHED_STATES = frozenset({RunState.SUCCEEDED, RunState.FAILED, RunState.CANCELLED})


class _Record(BaseModel):
    model_config = ConfigDict(from_attributes=True, extra="ignore")


class RunError(_Record):
    """Why a run or an attempt did not succeed."""

    type: str
    message: str
    traceback: str | None = None


class Progress(_Record):
    """Latest progress that a task reported."""

    percent: float | None = None
    message: str | None = None
    step: str | None = None
    data: dict[str, Any] | None = None


class LogRecord(_Record):
    """One log line of a run."""

    id: int
    run_id: str
    attempt: int
    time: datetime
    level: LogLevel
    message: str


class Run(_Record):
    """One request to execute a task."""

    id: str
    task: str
    queue: str
    state: RunState
    inputs: dict[str, Any]
    result: Any = None
    error: RunError | None = None
    failure_reason: FailureReason | None = None
    context: dict[str, Any] = Field(default_factory=dict)
    resource: str | None = None
    priority: int
    key: str | None = None
    child_key: str | None = None
    parent_id: str | None = None
    root_id: str
    event_id: str | None = None
    schedule_id: str | None = None
    attempt: int
    worker_id: str | None = None
    cancel_requested: bool
    progress: Progress = Field(default_factory=Progress)
    checkpoint: dict[str, Any] | None = None
    """What the task saved last with `ctx.save_checkpoint`."""
    created_at: datetime
    available_at: datetime
    start_before: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


class RunTree(BaseModel):
    """A run with its child runs."""

    run: Run
    children: list["RunTree"] = Field(default_factory=list)


class RunUpdate(BaseModel):
    """What changed since the previous update of a followed run."""

    run: Run
    logs: list[LogRecord] = Field(default_factory=list)
    children: list[Run] = Field(default_factory=list)


class Attempt(_Record):
    """One execution of a run by one worker."""

    run_id: str
    number: int
    worker_id: str
    claimed_at: datetime
    started_at: datetime | None = None
    ended_at: datetime | None = None
    outcome: str | None = None
    error: RunError | None = None


class Event(_Record):
    """A record that something happened."""

    id: str
    name: str
    resource: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    context: dict[str, Any] = Field(default_factory=dict)
    run_id: str | None = None
    chain_length: int = 0
    created_at: datetime
    processed_at: datetime | None = None


class TriggerMatch(_Record):
    """What happened when an event matched a trigger."""

    event_id: str
    trigger_name: str
    run_id: str | None = None
    outcome: Literal["started", "invalid", "chain_too_long"]
    error: str | None = None


class EventDetail(BaseModel):
    """An event with its trigger matches."""

    event: Event
    matches: list[TriggerMatch]


class Trigger(_Record):
    """A rule that starts a task when an event matches."""

    name: str
    source: Literal["code", "runtime"]
    event: str
    conditions: dict[str, Any] = Field(default_factory=dict)
    task: str
    inputs: dict[str, Any] | None = None
    enabled: bool


class Schedule(_Record):
    """A rule that starts a task once or repeatedly."""

    id: str
    key: str | None = None
    task: str
    inputs: dict[str, Any]
    context: dict[str, Any] = Field(default_factory=dict)
    at: datetime | None = None
    every_seconds: float | None = None
    cron: str | None = None
    timezone: str
    on_missed: MissedRule
    start_within_seconds: float | None = None
    enabled: bool
    next_at: datetime | None = None
    last_at: datetime | None = None
    last_outcome: Literal["started", "missed", "invalid"] | None = None


class WorkerInfo(_Record):
    """A worker that connected to the server."""

    id: str
    name: str
    identity: str
    queues: list[str]
    tasks: list[str]
    version: str
    slots: int
    last_seen_at: datetime
    stopped_at: datetime | None = None
    connected: bool = False


class QueueStatistics(BaseModel):
    """Priority and load of one queue."""

    queue: str
    priority: int = 0
    waiting: int = 0
    scheduled: int = 0
    running: int = 0
    blocked: int = 0
    oldest_waiting_seconds: float | None = None


class Settings(BaseModel):
    """Settings of the server part. All durations are in seconds unless the name says otherwise."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    server_processes: int = Field(default=1, ge=1)
    lease_seconds: float = Field(default=45, gt=0)
    confirm_seconds: float = Field(default=10, gt=0)
    report_interval_seconds: float = Field(default=5, gt=0)
    maintenance_interval_seconds: float = Field(default=5, gt=0)
    poll_interval_seconds: float = Field(default=1, gt=0)
    schedule_grace_seconds: float = Field(default=60, gt=0)
    max_worker_losses: int = Field(default=5, ge=0)
    max_chain_length: int = Field(default=10, ge=1)
    max_payload_bytes: int = Field(default=1_000_000, ge=1_000)
    keep_runs: timedelta | None = timedelta(days=30)
    keep_events: timedelta | None = timedelta(days=30)

    @model_validator(mode="after")
    def _check_durations(self) -> "Settings":
        if self.report_interval_seconds * 2 > self.lease_seconds:
            raise ValueError("lease_seconds must be at least twice report_interval_seconds, or workers lose their runs")
        return self
