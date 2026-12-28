# Use delivery plugins only as notifications

- Status: accepted
- Date: 2026-12-27

## Context

Several server processes need to know quickly that a run is ready. A broker such as Redis can do this, but it can also lose its data.

## Decision

A delivery plugin only wakes up requests that wait for work. After each notification, and regularly without one, the server claims a run in the database. A message contains the identifier of a run and nothing else.

## Consequences

- When Redis stops or loses its data, runs start at most about one second later. No run is lost.
- An application can change its delivery method at any restart.
- The database does the same work with and without a broker, so a broker does not increase the number of runs per second.
