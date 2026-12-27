# Accept five runtime dependencies

- Status: accepted
- Date: 2026-12-27

## Context

Every application that installs Stafett also installs its dependencies.

## Decision

| Package | Reason |
| --- | --- |
| `sqlalchemy` | Statements for two databases, and transactions shared with the application |
| `pydantic` | Validation of inputs, results and messages from their type annotations |
| `starlette` | The HTTP API. Applications built with FastAPI already have it |
| `httpx` | The requests of workers, over the network and inside the process |
| `cronsim` | Cron expressions with correct changes between summer and winter time |

The database drivers and the Redis client are optional: `stafett[sqlite]`, `stafett[postgres]` and `stafett[redis]`.

## Consequences

- A remote worker installs SQLAlchemy and Starlette although it does not use them. A separate package for workers can remove them later.
