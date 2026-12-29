# Release a version

The workflow `.github/workflows/release.yml` publishes the package on PyPI when you publish a GitHub release. It uses [trusted publishing](https://docs.pypi.org/trusted-publishers/), so the repository stores no PyPI token.

## Register the repository on PyPI

Do this once, before the first release. In the [publishing settings](https://pypi.org/manage/account/publishing/) of your PyPI account or organization, add a pending publisher for GitHub with these values:

- PyPI project name: `stafett`
- Owner: `opsmill`
- Repository name: `stafett`
- Workflow name: `release.yml`
- Environment name: `pypi`

A pending publisher does not reserve the name. PyPI creates the project when the workflow uploads the first version.

## Prepare the version

1. Create a branch from `main`.

2. Set the version, for example `0.2.0`:

   ```bash
   uv version 0.2.0
   ```

3. Write the changelog. This command also deletes the files in `changelog/` that it used:

   ```bash
   uv run towncrier build --yes
   ```

4. Run the checks:

   ```bash
   uv run invoke check
   ```

5. Open a pull request and merge it into `main`.

## Publish the version

1. On GitHub, create a release from `main` with a new tag, for example `v0.2.0`. Copy the section of this version from `CHANGELOG.md` into the description.

2. Publish the release. The workflow stops if the tag does not match the version in `pyproject.toml`.

3. Check that the workflow passes and that [PyPI](https://pypi.org/project/stafett/) shows the version.

PyPI does not accept the same version twice. To correct a published version, release a new one.
