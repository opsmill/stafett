"""Repository commands. Run `uv run invoke --list` to list them."""

from pathlib import Path

from invoke import Context, task

MAIN_DIRECTORY_PATH = Path(__file__).parent


def _run(ctx: Context, *commands: str) -> None:
    with ctx.cd(MAIN_DIRECTORY_PATH):
        for command in commands:
            print(f" - {command}")
            ctx.run(command)


@task(name="format")
def format_all(ctx: Context) -> None:
    """Format Python and Markdown files, and apply the safe lint fixes."""
    _run(ctx, "ruff check . --fix", "ruff format .", "rumdl fmt .")


@task
def lint_python(ctx: Context) -> None:
    """Check formatting, lint rules and types."""
    _run(ctx, "ruff format --check --diff .", "ruff check .", "ty check")


@task
def lint_yaml(ctx: Context) -> None:
    """Check YAML files."""
    _run(ctx, "yamllint -s .")


@task
def lint_markdown(ctx: Context) -> None:
    """Check Markdown files."""
    _run(ctx, "rumdl check .")


@task
def lint_prose(ctx: Context) -> None:
    """Check spelling and product names with Vale, which is installed separately."""
    _run(ctx, "vale README.md AGENTS.md dev")


@task(name="lint")
def lint_all(ctx: Context) -> None:
    """Run every linter except Vale."""
    lint_python(ctx)
    lint_yaml(ctx)
    lint_markdown(ctx)


@task
def test(ctx: Context) -> None:
    """Run the tests in parallel and report coverage."""
    _run(ctx, "pytest -n auto --cov --cov-report=term-missing")


@task
def check(ctx: Context) -> None:
    """Run the linters and the tests. Run this before every commit."""
    lint_all(ctx)
    test(ctx)
