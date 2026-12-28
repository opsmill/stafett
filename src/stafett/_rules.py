"""Rules without side effects: trigger conditions, input mappings and the times of schedules."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from cronsim import CronSim, CronSimError

from ._errors import InvalidInputError, TaskDefinitionError
from ._models import Event, JSONData

LIBRARY_EVENT_PREFIX = "stafett."
_EVENT_FIELDS = ("id", "name", "resource", "payload", "context", "run_id")


@dataclass(frozen=True, slots=True)
class EventPattern:
    """The events that a trigger reacts to. Create one with `on_event`."""

    event: str
    where: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.event or "*" in self.event[:-1]:
            raise TaskDefinitionError("An event name can contain * only as its last character")
        for path in self.where:
            _check_path(path)

    def matches(self, event: Event) -> bool:
        """Return whether the event has the name and meets every condition."""
        if self.event.endswith("*"):
            # Library events match only a pattern that names their prefix. Otherwise "*" would start
            # a run for each state change of its own runs.
            if not event.name.startswith(self.event[:-1]):
                return False
            if event.name.startswith(LIBRARY_EVENT_PREFIX) and not self.event.startswith(LIBRARY_EVENT_PREFIX):
                return False
        elif event.name != self.event:
            return False
        return all(_condition_holds(event, path, expected) for path, expected in self.where.items())


@dataclass(frozen=True, slots=True)
class EventField:
    """A reference to a field of an event, for example `payload.severity`. Create one with `from_event`."""

    path: str

    def __post_init__(self) -> None:
        _check_path(self.path)


InputMapping = Mapping[str, Any] | Callable[[Event], Mapping[str, Any]]


def on_event(event: str, where: Mapping[str, Any] | None = None) -> EventPattern:
    """Select events by name and conditions.

    Args:
        event: Name of the event. It can end with `*`.
        where: Expected value for each field, for example `{"payload.severity": "high"}`. A list
            matches when the field has one of its values.
    """
    return EventPattern(event, dict(where or {}))


def from_event(path: str) -> EventField:
    """Take the value of a task input from a field of the event, for example `resource`."""
    return EventField(path)


def _check_path(path: str) -> None:
    root, _, rest = path.partition(".")
    if root not in _EVENT_FIELDS or (rest and root not in ("payload", "context")):
        raise TaskDefinitionError(f"{path!r} is not a field of an event. Use one of {', '.join(_EVENT_FIELDS)}")


_MISSING = object()


def _lookup(event: Event, path: str) -> JSONData:
    root, *rest = path.split(".")
    value: Any = getattr(event, root)
    for part in rest:
        if not isinstance(value, Mapping) or part not in value:
            return _MISSING
        value = value[part]
    return value


def _condition_holds(event: Event, path: str, expected: JSONData) -> bool:
    value = _lookup(event, path)
    if value is _MISSING:
        return False
    if isinstance(expected, list | tuple | set | frozenset):
        return value in expected
    return value == expected


def map_inputs(event: Event, mapping: InputMapping) -> dict[str, Any]:
    """Build the inputs of a task from an event."""
    if not isinstance(mapping, Mapping):
        return dict(mapping(event))
    inputs: dict[str, Any] = {}
    for name, source in mapping.items():
        value = _lookup(event, source.path) if isinstance(source, EventField) else source
        if value is _MISSING:
            raise InvalidInputError(f"Event {event.name!r} has no field for the input {name!r}")
        inputs[name] = value
    return inputs


def dump_mapping(mapping: Mapping[str, Any]) -> dict[str, Any]:
    """Convert an input mapping into JSON data."""
    return {
        name: {"from_event": source.path} if isinstance(source, EventField) else {"value": source}
        for name, source in mapping.items()
    }


def load_mapping(data: Mapping[str, Any]) -> dict[str, Any]:
    """Convert stored JSON data into an input mapping."""
    return {
        name: from_event(source["from_event"]) if "from_event" in source else source["value"]
        for name, source in data.items()
    }


@dataclass(frozen=True, slots=True)
class Recurrence:
    """When a schedule starts its task: once, at an interval, or with a cron expression."""

    at: datetime | None = None
    every: timedelta | None = None
    cron: str | None = None
    timezone: str = "UTC"

    def __post_init__(self) -> None:
        if (self.at is not None) + (self.every is not None) + (self.cron is not None) != 1:
            raise InvalidInputError("A schedule needs exactly one of at, every and cron")
        if self.at is not None and self.at.tzinfo is None:
            raise InvalidInputError("The time of a schedule needs a time zone")
        if self.every is not None and self.every < timedelta(seconds=1):
            raise InvalidInputError("The interval of a schedule must be at least one second")
        try:
            zone = ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise InvalidInputError(f"Unknown time zone {self.timezone!r}") from exc
        if self.cron is not None:
            try:
                next(CronSim(self.cron, datetime(2000, 1, 1, tzinfo=zone)))
            except (CronSimError, StopIteration) as exc:
                raise InvalidInputError(f"Invalid cron expression {self.cron!r}") from exc

    def first(self, now: datetime) -> datetime:
        """Return the first time of a new schedule."""
        if self.at is not None:
            return self.at.astimezone(UTC)
        following = self.after(now, now)
        assert following is not None  # only a one-time schedule has no following time
        return following

    def after(self, previous: datetime, now: datetime) -> datetime | None:
        """Return the first time after `now`, or None when the schedule is finished."""
        if self.every is not None:
            steps = max((now - previous) // self.every, 0) + 1
            return previous + steps * self.every
        if self.cron is not None:
            local = max(now, previous).astimezone(ZoneInfo(self.timezone))
            return next(CronSim(self.cron, local)).astimezone(UTC)
        return None
