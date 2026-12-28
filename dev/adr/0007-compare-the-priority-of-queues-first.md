# Compare the priority of queues before the priority of runs

- Status: accepted
- Date: 2026-12-28

## Context

A worker can serve several queues. Before this decision, a queue was only a name, and the priority of each run decided the order across all queues of a worker. To give one kind of work precedence, a developer had to choose the priorities of all tasks together.

## Options

1. Add the priority of the queue to the priority of the run. A high priority of a run could then exceed the priority of another queue.
2. Give each queue a share of the runs, so that every queue makes progress. The order is then difficult to predict.
3. Compare the priority of the queue first, and the priority of the run only inside one queue.

For option 3, the server can save the priority of the queue with each run, or read it from the declarations when a worker asks for a run.

## Decision

Option 3. The server reads the priority from the declarations when a worker asks for a run. The order of the names in the list of a worker has no effect.

A queue that is not declared has the priority 0, so existing applications keep their order.

## Consequences

- An operator can tell from the priorities of the queues which run starts next.
- A new priority also applies to runs that wait already, and the tables do not change.
- A queue with a low priority receives no worker while queues with a higher priority always have waiting runs. A separate worker for this queue prevents that.
- A child waits in the queue of its own task, also when the queue of its parent has a higher priority.
- The priority does not interrupt runs that execute. When long runs use every slot, a run with a high priority waits. A separate worker for its queue prevents that.
