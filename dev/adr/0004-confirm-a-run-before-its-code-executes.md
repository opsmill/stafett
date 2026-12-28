# Confirm a run before its code executes, and let the task decide about repetition

- Status: accepted
- Date: 2026-12-27

## Context

When a worker disappears, the server does not know how much of the task happened. Repeating a change to a network device can cause an outage. Failing each interrupted run is not acceptable either.

## Decision

- A worker holds a run with a lease of 45 seconds and renews it with a report every 5 seconds. The attempt number is part of each request, so a worker cannot change a run after another attempt has started.
- The worker sends a first report before it executes any code. If this report does not arrive within 10 seconds, no code has executed, so the run returns to its queue.
- After the first report, the rule `on_worker_lost` of the task applies: `fail` (the default), `retry`, or `wait_for_operator`.
- The same rules apply when a worker stops normally and returns its runs.

## Consequences

- Only the developer of the task can state that a repetition is safe.
- Each run needs one additional request.
- The code of a task can execute more than once, but never at the same time on two workers that respect the end of their lease. Code that blocks the event loop or ignores its cancellation can break this rule.
- An interruption of the server that lasts longer than the lease counts as the loss of its workers.
