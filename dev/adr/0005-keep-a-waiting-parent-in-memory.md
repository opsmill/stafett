# Keep a parent that waits for a child in the memory of its worker

- Status: accepted
- Date: 2026-12-27

## Context

A task can start child tasks and wait for them. When its worker stops, the parent must continue without repeating the children that succeeded.

## Options

1. Save each step of the parent and replay it, as a workflow engine does. The code of the parent must then be deterministic.
2. Stop the parent when it waits, and execute it again from the start when the child finishes.
3. Keep the parent in memory while it waits. Execute it from the start only after an interruption.

## Decision

Option 3. Each child has a key inside its parent. When the parent executes again, `ctx.run` finds the child with the same key and returns its recorded result. A child executes again only if its own code raised an error in an earlier attempt of the parent.

A waiting parent uses no execution slot, so a worker with one slot can execute a parent and its children.

## Consequences

- The code of a parent is normal Python. It has no rules about determinism.
- Code between two children can execute twice after an interruption, so developers put each change to another system in a child.
- A waiting parent uses memory and an open request. Thousands of parents that wait for days need another design.
- When a child finishes, its parent continues at once. A worker can then execute more runs than its number of slots for a short time.
