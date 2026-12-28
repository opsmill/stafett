# Quickstart: validate the first version

Prerequisites: `uv sync`. The PostgreSQL and Redis tests need the server programs on the machine; the fixtures start temporary servers.

| Scenario | Command | Expected result |
| --- | --- | --- |
| All linters and tests | `uv run invoke check` | Everything passes. The summary lists skipped tests when PostgreSQL or Redis is missing |
| Example application | see [examples/fleet/README.md](../../examples/fleet/README.md) | The page shows devices, runs and live progress |
| Interrupted backup | Start a backup in the example, stop the agent during "wait for backup", start it again | The backup finishes and the cluster contains one backup |
| Drift detection | Change a device in the example and start drift detection | One remediation run for that device |
