# Python conventions

`pyproject.toml` contains the ruff, ty and pytest settings. This page lists what those tools cannot check completely.

## Library code

- Stafett runs inside the user's application. Do not configure logging, install signal handlers or start an event loop when a module is imported.
- Keep runtime dependencies to a minimum. Each one can conflict with the dependencies of the user's application.
- Use `logging.getLogger(__name__)`, never `print`.
- Prefix internal modules and names with an underscore. A name without an underscore is part of the public API.

## Async code

- Use `asyncio.TaskGroup` to run several coroutines. When you must use `asyncio.create_task`, keep a reference to the task, because Python can otherwise delete it before it completes.
- Do not catch `asyncio.CancelledError` without raising it again.
- Run blocking work with `asyncio.to_thread`.

## Tests

- Write async tests as `async def test_...`. They need no marker, because `asyncio_mode` is `auto`.
- Do not wait with `asyncio.sleep` for a result. Wait for an event or a future, so that the test does not depend on timing.
- A warning makes a test fail. Fix the cause of the warning.
