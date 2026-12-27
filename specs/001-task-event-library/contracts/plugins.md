# Contract: plugins

An application passes a plugin object to `configure`. A package can also register a plugin class with a Python entry point in the group `stafett.storage`, `stafett.delivery` or `stafett.worker_auth`, and an application loads it with `stafett.plugins.load(group, name)`.

| Interface | Methods | Shared test suite |
| --- | --- | --- |
| `Storage` | `migrate`, `check`, `begin`, `read`, `try_lock`, `insert_or_ignore` | `stafett.testing.StorageSuite` |
| `Delivery` | `start`, `stop`, `ready`, `wait` | `stafett.testing.DeliverySuite` |
| `WorkerAuth` | `bind`, `authenticate` | `stafett.testing.WorkerAuthSuite` |

Each plugin has a set `capabilities`. The only capability of this version is `multiple_servers`. `configure(settings=Settings(server_processes=2))` raises `ConfigurationError` when the storage or the delivery does not have it.

## Rules

- `Delivery.ready` must not raise an error to the application. A lost message is allowed.
- `Delivery.wait` returns when a run may be ready or when the time is over. Returning too early is allowed.
- `WorkerAuth.authenticate` returns the identity with its queues, its tasks and the tasks that it may start, or `None`.
