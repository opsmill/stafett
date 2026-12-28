# Getting started

## Set up the repository

1. Install [uv](https://docs.astral.sh/uv/). It also installs the Python version from `.python-version`.

2. Install the package and the development tools:

   ```bash
   uv sync
   ```

3. Check that the linters and the tests pass:

   ```bash
   uv run invoke check
   ```

   The tests start their own database servers:

   - PostgreSQL needs the installed server programs, `initdb` and `pg_ctl`.
   - Redis uses the installed `redis-server`. Without this program, the tests start a Redis container with [Testcontainers](https://testcontainers-python.readthedocs.io/), which needs Docker.

   On your computer, the tests of a server that is not available are skipped. In CI, the Redis tests fail when Docker is not available.

[Vale](https://vale.sh/docs/install) checks spelling and product names. It is a separate program, so `invoke check` does not run it. CI does. To run it on your computer, install it, then run `uv run invoke lint-prose`.

## Submit a change

1. Create a branch from `main`.

2. Make the change and add tests for it.

3. If users notice the change, add a changelog file:

   ```bash
   uv run towncrier create -c "Describe the change in one line" 12.fixed.md
   ```

   Replace `12` with the number of the issue or the pull request. Without a number, use a short name that starts with `+`, for example `+retry-delay.fixed.md`. The types are `security`, `removed`, `deprecated`, `added`, `changed`, `fixed` and `housekeeping`.

4. Format the files, then run the checks:

   ```bash
   uv run invoke format
   uv run invoke check
   ```

5. Open a pull request. CI runs the same checks, plus Vale, and runs the tests on every supported Python version.
