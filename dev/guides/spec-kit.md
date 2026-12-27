# Spec Kit

This repository uses [Spec Kit](https://github.com/github/spec-kit) 1.5.1 with the `opsmill-sdd` bundle 1.0.3 from [opsmill-speckit](https://github.com/opsmill/opsmill-speckit). The files are committed, so the individual skills need no installation.

## Install the Spec Kit command

The `prep`, `implement` and `auto` skills start workflows with the `specify` command. Install it once on your computer:

```bash
uv tool install specify-cli==1.5.1
```

Run `uv sync` too. The Spec Kit scripts use the Python environment of the repository to read YAML files.

## Write the constitution first

`.specify/memory/constitution.md` holds the principles that Spec Kit checks each plan against. It is still the empty template. Run `/speckit-constitution` in Claude Code to write it.

## Prepare and implement a feature

| Step | Skill | Result |
| --- | --- | --- |
| Prepare | `/speckit-opsmill-prep <description>` | `spec.md`, `plan.md` and `tasks.md` in a new directory in `specs/` |
| Implement | `/speckit-opsmill-implement` | The code, a review and a report |
| Prepare and implement without a pause | `/speckit-opsmill-auto <description>` | All of the above |
| Keep what lasts | `/speckit-opsmill-extract` | Records and pages in `dev/adr/`, `dev/knowledge/` and `dev/guidelines/` |

The first three skills commit their work, and they stop if the repository has uncommitted changes. The [opsmill-speckit README](https://github.com/opsmill/opsmill-speckit#workflows) lists the tools that Claude Code must be allowed to use during these workflows.

## Update

Install the new version of the `specify` command, then run:

```bash
specify integration upgrade claude
specify bundle update opsmill-sdd
```

During the bundle installation, Spec Kit prints "Refusing to use symlinked agent skills directory", because `.claude/skills` is a symbolic link to `.agents/skills`. With the versions above, the skills are still installed correctly. After an update, check that `source` in `.agents/skills/speckit-critique-run/SKILL.md` and `.agents/skills/speckit-reconcile-run/SKILL.md` still names an `-opsmill` preset.

Then update the versions on this page.
