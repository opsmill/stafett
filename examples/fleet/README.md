# Fleet: an example application that uses Stafett

Fleet is a small FastAPI application that manages network devices and deployments. It has its own users, permissions, database and page. This example shows what a team changes in such an application to run tasks in the background, start tasks from events, run tasks on a schedule and execute tasks on a remote machine.

The devices and the cluster are simulated with files, so you need no other system.

## Run the application

Do these steps in the directory `examples/fleet`. The application saves its data in `examples/fleet/data`.

1. Start the application.

   ```bash
   uv run uvicorn fleet.app:app --timeout-graceful-shutdown 3
   ```

2. Create the token of the cluster agent, in another terminal.

   ```bash
   uv run python -m fleet.issue_token > agent.token
   ```

3. Start the cluster agent. It receives only the address of the application and the token.

   ```bash
   uv run stafett worker fleet.agent:agent_tasks --server http://localhost:8000/tasks --queue cluster --token-file agent.token
   ```

4. Open <http://localhost:8000>.

The page lets you choose a user, because this example has no passwords:

- `ada` is an administrator and views everything, including the workers and the schedules.
- `noor` is an operator of the network team. They change the devices and the deployment of their team.
- `sam` is a viewer of the network team.

## Back up a deployment and interrupt the agent

1. Sign in as `ada` and select **Back up** next to `billing`. The run and its two child runs appear, and the progress changes without reloading the page.
2. Stop the agent process with `kill -9` while the backup is at about 50 percent.
3. Start the agent again. Within about 12 seconds the run continues with attempt 2 and waits for the same backup.
4. List `data/cluster`. It contains one backup.

If you stop the agent during `create_cluster_backup`, the run waits for an operator, because nobody knows whether the cluster started the backup. The page then asks what happened.

## Repair a device that has drifted

1. Sign in as `noor` and select **Change by hand** next to a device. This changes the device outside the application.
2. Select **Check for drift now**. One child run checks each device. The device that changed causes an event, and the event starts `restore_configuration` for this device only.

The same check also runs each hour. As `ada`, you can pause this schedule.

## Upgrade a device in a change window

Select **Upgrade in 1 min**. The run waits until the start of the window. If no worker can start it within 15 minutes, it fails, so that a change does not happen outside its window. Two changes of the same device never run at the same time.

## What the integration adds to the application

The files `database.py`, `users.py` and `simulators.py` do not import Stafett. The integration consists of these parts:

| File | What it adds |
| --- | --- |
| `fleet/tasks.py` | The tasks, triggers and schedules that run inside the application |
| `fleet/agent.py` | The tasks of the agent. This file does not import the database of the application |
| `fleet/app.py` | The configuration in `lifespan`, the function `authorize`, the mounted API, and `tasks.start` in the routes |
| `fleet/issue_token.py` | A command that creates the token of the agent |
| `fleet/page.html` | Requests to `/tasks/api/v1` for the runs and their progress |

In `back_up`, the application saves its own `Backup` record and starts the run in one transaction. Either both exist or neither does.

## Use PostgreSQL

Set `FLEET_DATABASE_URL`, for example `postgresql+asyncpg://user:password@localhost/fleet`, for the application and for `fleet.issue_token`. No other change is necessary.

## Run the tests

Do this in the root directory of the repository:

```bash
uv run pytest examples/fleet/tests
```

- `test_fleet_tasks.py` runs the tasks in memory, with a clock that the test controls.
- `test_fleet_app.py` tests the routes and the permissions of the application.
- `test_fleet_agent.py` starts the real processes, kills the agent during a backup and counts the backups.
