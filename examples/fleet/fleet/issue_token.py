"""Create the token of the cluster agent: `python -m fleet.issue_token > agent.token`."""

import asyncio
from contextlib import suppress

from stafett import NotFoundError
from stafett.auth import WorkerTokens
from stafett.storage import SQLStorage

from .database import create_engine
from .settings import Settings
from .tasks import tasks

NAME = "cluster-agent"


async def issue() -> str:
    """Replace the token of the agent and return the new one."""
    engine = create_engine(Settings())
    storage = SQLStorage(engine)
    await storage.migrate()
    tasks.configure(storage=storage, worker_auth=WorkerTokens())
    try:
        with suppress(NotFoundError):
            await tasks.revoke_worker_token(NAME)
        return await tasks.create_worker_token(NAME, queues=["cluster"])
    finally:
        await engine.dispose()


if __name__ == "__main__":
    print(asyncio.run(issue()))
