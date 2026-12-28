# Let the application check the lease of a run

- Status: accepted
- Date: 2026-12-28

## Context

The inputs, results and logs of a run are saved as plain text, so a task cannot receive a secret as an input. A task on a remote worker therefore reads the secret from the API of the application, and it can also write to that API. A worker that lost its run must not read or write there, because another worker can execute the run at the same time. Only Stafett knows which worker has the lease.

## Options

1. Encrypt the inputs in Stafett. Each application then manages keys through Stafett, and writes from the task are still not protected.
2. Give each attempt a separate token, which the application verifies. This adds a second credential next to the worker token.
3. Let the application ask Stafett if an attempt has the lease, in the transaction of the application.

## Decision

Option 3: `TaskApp.check_lease(run_id, attempt, worker=..., session=...)`. The application authenticates the request itself and gives the name of the worker identity.

With a session, Stafett locks the row of the run until the transaction ends. The recovery loop skips a locked row, so the run stays with this attempt until the application has saved its data.

## Consequences

- The application adds the run identifier and the attempt to the requests of its tasks.
- A transaction that checks a lease must be short, because the reports of the worker wait for the same row.
- The check does not renew the lease.
