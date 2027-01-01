# AGENTS.md

Instructions for AI coding agents that work in this repository. `CLAUDE.md` imports this file.

## Repository overview

Stafett is a Python library that adds async tasks, events and schedules to any application, without a separate orchestration service.

Stafett is a prototype, and its public API can still change. Read `dev/knowledge/architecture.md` before you change `src/stafett/`: it explains which module does what and which rules every change must keep.

## Commands

| Purpose | Command |
| --- | --- |
| Install the package and the development tools | `uv sync` |
| Run every linter and the tests | `uv run invoke check` |
| Format the files and apply safe fixes | `uv run invoke format` |
| Run one test | `uv run pytest tests/test_package.py::test_version_matches_package_metadata` |
| Add a runtime dependency | `uv add <package>` |
| Add a development dependency | `uv add --dev <package>` |

Run `uv run invoke check` before you report a change as complete. If it fails, fix the cause. Do not disable the rule or the test.

## Repository layout

- `src/stafett/`: the library. Users install only this directory.
- `tests/`: the pytest tests. The directories match those of `src/stafett/`.
- `examples/fleet/`: an application that uses Stafett, with its own tests. It shows the integration and is not part of the package.
- `changelog/`: one file for each change that users notice.
- `dev/`: the reference for contributors. Read the file that matches your task:
  - `dev/guides/getting-started.md`: set up the repository and submit a change.
  - `dev/guides/releasing.md`: prepare a version and publish it on PyPI.
  - `dev/guides/spec-kit.md`: prepare and implement a feature with Spec Kit.
  - `dev/guidelines/python.md`: conventions for Python code and tests.
  - `dev/knowledge/architecture.md`: the parts of Stafett, the life of a run and the known limits.
  - `dev/knowledge/CONTEXT.md`: what Stafett is and what is not decided yet.
  - `dev/adr/`: the design decisions and their reasons.
- `.agents/`: the skills, commands and rules that all agents share. The `skills`, `commands` and `rules` entries in `.claude/` are symbolic links to it, so edit the files in `.agents/`.

## Spec-driven development

This repository uses [Spec Kit](https://github.com/github/spec-kit) with the `opsmill-sdd` bundle from [opsmill-speckit](https://github.com/opsmill/opsmill-speckit). `dev/guides/spec-kit.md` explains how to use and update it.

- `/speckit-opsmill-prep` writes the spec, the plan and the tasks of a feature.
- `/speckit-opsmill-implement` implements the tasks.
- `/speckit-opsmill-extract` copies the lasting decisions and knowledge from a completed spec into `dev/`.

Spec Kit generates `.specify/` and `.agents/skills/speckit-*/`. Do not edit those files by hand, because an update replaces them. The exception is `.specify/memory/constitution.md`, which holds the principles of the project.

## Conventions

- Annotate every function. `ruff` reports missing annotations and `ty` checks the types.
- Do not block the event loop in async code.
- Export the public API from `src/stafett/__init__.py` and list each name in `__all__`.
- Add a test for each change in behavior. For a bug, write the failing test first.
- Add a changelog file for each change that users notice, for example `changelog/12.fixed.md`. `dev/guides/getting-started.md` lists the types.

## Ask first

- Adding a runtime dependency, because every application that uses Stafett installs it too.
- Changing or removing a public name.
- Changing the supported Python versions, the CI workflow or the build configuration.

## Never

- Commit secrets.
- Edit `uv.lock` or the released sections of `CHANGELOG.md` by hand.
- Add a component that users must run as a separate service.
