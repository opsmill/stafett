# Contract: HTTP API

All bodies are JSON. All paths are relative to the path where the application mounts Stafett. An error has the form `{"error": {"code": "...", "message": "..."}}`.

## Worker API, version 1: `/worker/v1`

Each request has the headers `Authorization` and `Stafett-Protocol: 1`. Another version receives status 426 with both versions in the message.

| Request | Body | Answer |
| --- | --- | --- |
| `POST /claim` | `worker_id`, `name`, `version`, `queues`, `tasks`, `slots`, `wait` in seconds (at most 30) | 200 with an assignment, or 204 when no run is available in time |
| `POST /runs/{id}/report` | `attempt`, optional `progress`, `logs` | 200 `{"cancel_requested": bool}`. The first report confirms the attempt. Each report renews the lease |
| `POST /runs/{id}/complete` | `attempt`, `outcome` (`succeeded`, `failed`, `cancelled`, `returned`), `result`, `error`, `logs`, `progress` | 200 |
| `POST /runs/{id}/children` | `attempt`, `key`, `task`, `inputs` | 200 with the child run |
| `POST /runs/{id}/children/{child}/wait` | `attempt`, `wait` | 200 with the state, result and error of the child |
| `POST /runs/{id}/events` | `attempt`, `key`, `name`, `resource`, `payload`, `context` | 200 with the event identifier |
| `POST /stop` | `worker_id` | 200. The worker is shown as stopped |

| Status | Code | What the worker does |
| --- | --- | --- |
| 401 | `unauthenticated` | Stops with an error |
| 403 | `forbidden` | Stops with an error on a claim. Raises an error in the task otherwise |
| 409 | `lease_lost` | Stops the task and reports nothing more |
| 409 | `cancelled` | Cancels the task |
| 422 | `invalid` | Raises an error in the task |

A request about a child returns 404 when the child belongs to another run. A claim returns 403 when another identity uses the `worker_id`. A repeated `complete` with the recorded outcome returns 200. A child that needs a concurrency key of its own ancestor returns 422.

After a network failure or a status of 500 or above, the worker repeats the request while its lease is valid.

## User API, version 1: `/api/v1`

Each request calls the `authorize` function of the application. Without this function, each request receives status 403. A request that changes data must have the content type `application/json`, so that a form on another website cannot send it with the user's cookies.

| Request | Action given to `authorize` |
| --- | --- |
| `GET /runs?task&state&resource&context.<field>&created_after&created_before&limit&before` | `view` for each run |
| `POST /runs` with `task`, `inputs`, `key` | `start`, and `view` for the returned run when a key is given |
| `GET /runs/{id}`, `/runs/{id}/tree`, `/runs/{id}/logs`, `/runs/{id}/attempts` | `view` |
| `GET /runs/{id}/follow`: server-sent events | `view` |
| `POST /runs/{id}/cancel` | `cancel` |
| `POST /runs/{id}/resolve` with `outcome`, `result` | `resolve` |
| `GET /events`, `GET /events/{id}` | `manage` |
| `GET /schedules`, `PATCH /schedules/{id}`, `DELETE /schedules/{id}` | `manage` |
| `GET /triggers`, `PATCH /triggers/{name}` | `manage` |
| `GET /workers`, `GET /queues` | `manage` |

- A page of `GET /runs` contains only the runs that the user may view, so it can be short although more runs exist. The header `Stafett-Next` then contains the value of `before` for the next request. One request reads at most about 1,000 runs.
- `GET /runs/{id}/follow` ends after 60 seconds. A browser reconnects with the header `Last-Event-ID` and does not receive the same logs again. The message `end` says that the run is finished.
- The database is not available: status 503. The data cannot be saved: status 422.
