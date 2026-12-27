# Project context

## What Stafett is

Stafett is a Python library that adds async tasks, events and schedules to any application, without a separate orchestration service. Source: the description of the [GitHub repository](https://github.com/opsmill/stafett).

## What is not known yet

- The definitions of "task", "event" and "schedule" in Stafett, and the public API for each one.
- Whether tasks and schedules must continue after the application restarts, and where Stafett stores their state.
- Whether several processes can share the same tasks and schedules.
- The repository tier, the code owners and the license.

When one of these is decided, update this page. If the decision affects the design, also add a record in `dev/adr/`.
