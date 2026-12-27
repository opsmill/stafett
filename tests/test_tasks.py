from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel, Field, SecretStr, ValidationError

from stafett import InvalidInputError, RunContext, Settings, TaskApp, TaskDefinitionError


class Mode(StrEnum):
    FULL = "full"


class Target(BaseModel):
    name: str
    port: int = 22


async def deploy(ctx: RunContext, target: Target, when: datetime, mode: Mode = Mode.FULL) -> Target:
    return target


def test_inputs_keep_their_types_through_json() -> None:
    task = TaskApp().task()(deploy)
    when = datetime(2027, 1, 1, tzinfo=UTC)

    stored = task.bind((Target(name="a"),), {"when": when})

    assert stored == {"target": {"name": "a", "port": 22}, "when": "2027-01-01T00:00:00Z", "mode": "full"}
    assert task.parse(stored) == {"target": Target(name="a"), "when": when, "mode": Mode.FULL}


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [((), {}), ((1, 2, 3, 4), {}), (("x",), {"when": "no date"}), ((), {"target": {}, "when": 0, "extra": 1})],
)
def test_invalid_inputs_are_refused(args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
    task = TaskApp().task()(deploy)

    with pytest.raises(InvalidInputError):
        task.bind(args, kwargs)


def test_inputs_of_an_older_version_receive_new_defaults() -> None:
    task = TaskApp().task()(deploy)

    parsed = task.parse({"target": {"name": "a"}, "when": "2027-01-01T00:00:00Z"})

    assert parsed["mode"] is Mode.FULL


def test_result_is_validated() -> None:
    async def count(ctx: RunContext) -> int:
        return 0

    task = TaskApp().task()(count)

    assert task.dump_result(3) == 3
    with pytest.raises(InvalidInputError):
        task.dump_result("many")


def test_result_that_json_cannot_represent_is_refused() -> None:
    async def ratio(ctx: RunContext) -> float:
        return 0

    with pytest.raises(InvalidInputError):
        TaskApp().task()(ratio).dump_result(float("nan"))


def test_concurrency_applies_to_each_value_of_the_key() -> None:
    async def write(ctx: RunContext, device: UUID, text: str) -> None: ...

    task = TaskApp().task(concurrency_key="device")(write)
    first, second = UUID(int=1), UUID(int=2)

    assert task.concurrency_slot(task.bind((first, "a"), {})) == task.concurrency_slot(task.bind((first, "b"), {}))
    assert task.concurrency_slot(task.bind((first, "a"), {})) != task.concurrency_slot(task.bind((second, "a"), {}))
    assert task.concurrency_slot(task.bind((first, "a"), {}))[1] == 1


def _no_context() -> None: ...


async def _no_parameter() -> None: ...


async def _no_annotation(ctx: RunContext, value) -> None: ...  # noqa: ANN001


async def _reserved(ctx: RunContext, key: str) -> None: ...


async def _variable(ctx: RunContext, *values: int) -> None: ...


@pytest.mark.parametrize("function", [_no_context, _no_parameter, _no_annotation, _reserved, _variable])
def test_incorrect_functions_are_refused(function: Any) -> None:  # noqa: ANN401
    with pytest.raises(TaskDefinitionError):
        TaskApp().task()(function)


@pytest.mark.parametrize(
    "options",
    [
        {"timeout": 0},
        {"retries": -1},
        {"concurrency": 0},
        {"concurrency_key": "unknown"},
        {"on_worker_lost": "ignore"},
    ],
)
def test_incorrect_options_are_refused(options: dict[str, Any]) -> None:
    with pytest.raises(TaskDefinitionError):
        TaskApp().task(**options)(deploy)


def test_two_tasks_cannot_have_the_same_name() -> None:
    tasks = TaskApp()
    tasks.task()(deploy)

    with pytest.raises(TaskDefinitionError):
        tasks.task()(deploy)

    other = TaskApp()
    other.task()(deploy)
    with pytest.raises(TaskDefinitionError):
        tasks.include(other)


class Aliased(BaseModel):
    device_id: int = Field(alias="deviceId")


def test_models_with_aliases_are_inputs_and_results() -> None:
    async def work(ctx: RunContext, value: Aliased) -> Aliased:
        return value

    task = TaskApp().task()(work)
    value = Aliased(deviceId=1)

    assert task.parse(task.bind((value,), {})) == {"value": value}
    assert task.parse_result(task.dump_result(value)) == value


def test_secret_inputs_are_refused() -> None:
    async def work(ctx: RunContext, password: SecretStr) -> None: ...

    with pytest.raises(TaskDefinitionError, match="secret"):
        TaskApp().task()(work)


def test_settings_that_lose_every_run_are_refused() -> None:
    with pytest.raises(ValidationError, match="lease_seconds"):
        Settings(lease_seconds=5, report_interval_seconds=5)
