# Project context

## What Stafett is

Stafett is a Python library that adds async tasks, events and schedules to any application, without a separate orchestration service. Source: the description of the [GitHub repository](https://github.com/opsmill/stafett).

## Current status

Stafett is a prototype. For now it has no repository tier and no code owners, so it has no `CODEOWNERS` file.

The license is Apache-2.0.

## Terms

- Task: an async function that Stafett can execute in the background.
- Run: one request to execute a task, with its inputs, state and result.
- Attempt: one execution of a run. A run can have several attempts.
- Child: a run that another run started.
- Event: a record that something happened, such as `device.drift_detected`.
- Trigger: a rule that starts a task when an event matches.
- Schedule: a rule that starts a task at a time, at an interval or with a cron expression.
- Worker: the part that asks for runs and executes them, inside the application or on another machine.
- Queue: a name that connects a task with the workers that can execute it. Its priority decides which queue a worker of several queues serves first.

[Architecture](architecture.md) explains how these work together.

## What is not known yet

- Which application of OpsMill uses Stafett first.
- When the public API is stable.
- Whether workers get their own package, without the dependencies of the server part.

When one of these is decided, update this page. If the decision affects the design, also add a record in `dev/adr/`.
