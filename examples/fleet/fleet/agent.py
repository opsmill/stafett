"""Tasks of the agent that runs inside the cluster.

The agent is a separate process. It connects to the application with an address and a token. This
module does not import the database of the application, so the agent needs no database credentials.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from stafett import RunContext, TaskApp

from .settings import Settings
from .simulators import Cluster


@asynccontextmanager
async def cluster() -> AsyncGenerator[Cluster]:
    """Connect to the cluster. A worker calls this once when it starts."""
    settings = Settings()
    yield Cluster(settings.data / "cluster", settings.step_seconds)


agent_tasks: TaskApp[Cluster] = TaskApp(lifespan=cluster)


@agent_tasks.task(queue="cluster", on_worker_lost="wait_for_operator")
async def create_cluster_backup(ctx: RunContext[Cluster], deployment: str) -> str:
    """Start a backup. Repeating this could create a second backup, so an operator decides."""
    backup_id = await ctx.resources.create_backup(deployment)
    ctx.log(f"The cluster started backup {backup_id}")
    return backup_id


@agent_tasks.task(queue="cluster", on_worker_lost="retry", retries=3, retry_delay=5)
async def wait_for_cluster_backup(ctx: RunContext[Cluster], backup_id: str) -> int:
    """Wait until a backup is complete and return its size. Repeating this is safe."""
    percent, size = 0.0, 0
    while percent < 100:
        percent, size = await ctx.resources.next_step(backup_id)
        ctx.progress(percent, f"{size} MB copied")
    ctx.log(f"Backup {backup_id} is complete")
    return size


@agent_tasks.task(queue="cluster", on_worker_lost="retry", timeout=3600)
async def back_up_deployment(ctx: RunContext[Cluster], deployment: str) -> int:
    """Back up a deployment.

    When the agent stops during this task, another agent executes it again. The first child already has
    a result then, so the task continues to wait for the same backup.
    """
    ctx.progress(0, "Starting the backup")
    backup_id = await ctx.run(create_cluster_backup, deployment)
    ctx.progress(10, f"Waiting for {backup_id}")
    size = await ctx.run(wait_for_cluster_backup, backup_id)
    ctx.progress(100, f"{backup_id} is complete")
    return size
