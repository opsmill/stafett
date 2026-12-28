# Use the HTTP API for every worker, also inside the application

- Status: accepted
- Date: 2026-12-27

## Context

A worker can run inside the application, or in a customer network or a cluster where it must not have database credentials.

## Options

1. Give the worker in the application direct access to the database, and remote workers an HTTP API.
2. Use the HTTP API for every worker.

## Decision

Option 2. The worker inside the application sends the same requests to the same ASGI application, without a network connection. Requests have a protocol version. A worker with another version is refused with an explanation.

## Consequences

- There is one path for claims, reports and results, so tests of one kind of worker also cover the other.
- Moving a task to a remote machine does not change its code.
- The worker inside the application spends some time on converting data to JSON.
- An open request for work can delay the end of the web server. Applications set a limit, such as `--timeout-graceful-shutdown 3` for uvicorn.
