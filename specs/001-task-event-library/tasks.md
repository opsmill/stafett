# Tasks: First version of the Stafett task and event library

**Input**: Design documents from `/specs/001-task-event-library/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Tests**: required by principle V of the constitution.

**Format**: `[ID] [P?] [Story] Description`. `[P]` marks a task that can be done in parallel with others.

## Phase 1: Setup

- [x] T001 Add the dependencies, the optional dependencies, the command and the entry points in `pyproject.toml`
- [ ] T002 Start temporary PostgreSQL and Redis servers for the tests in `tests/conftest.py`

## Phase 2: Foundation

- [x] T003 [P] Write the exceptions in `src/stafett/_errors.py` and the records in `src/stafett/_models.py`
- [x] T004 [P] Write the interfaces in `src/stafett/plugins.py`
- [x] T005 Write the tables, the migration and both storages in `src/stafett/storage.py`
- [x] T006 [P] Write the declaration and validation of tasks in `src/stafett/_tasks.py`
- [ ] T007 [P] Test the declaration and validation in `tests/test_tasks.py`

## Phase 3: User story 1, run a task that survives a failure (P1)

- [x] T008 [US1] Write start, claim, report, complete, recovery and child runs in `src/stafett/_engine.py`
- [x] T009 [US1] Write the server lifecycle and its loops in `src/stafett/_server.py`
- [x] T010 [US1] Write the worker in `src/stafett/_worker.py` and the context in `src/stafett/_context.py`
- [x] T011 [US1] Write `TaskApp` in `src/stafett/_app.py`
- [ ] T012 [US1] Test transactions, keys, retries, timeouts, concurrency and operator decisions in `tests/test_runs.py`
- [ ] T013 [US1] Test child runs, slots, repeated parents and cancellation in `tests/test_children.py`
- [ ] T014 [US1] Test lost workers, unconfirmed attempts, late reports and returned runs in `tests/test_recovery.py`

## Phase 4: User story 2, remote worker (P1)

- [x] T015 [US2] Write the worker API in `src/stafett/_protocol.py` and `src/stafett/_http.py`
- [x] T016 [US2] Write worker tokens in `src/stafett/auth.py` and the command in `src/stafett/_cli.py`
- [ ] T017 [US2] Test authentication, permissions, versions and ownership in `tests/test_worker_api.py`
- [ ] T018 [US2] Test the command as a separate process, with a stop and with a kill, in `tests/test_remote_worker.py`

## Phase 5: User story 3, follow and control runs (P1)

- [x] T019 [US3] Write following, waiting, filters and statistics, and the user API
- [ ] T020 [US3] Test permissions, filters, live updates and cancellation in `tests/test_user_api.py`

## Phase 6: User story 4, events and triggers (P2)

- [x] T021 [P] [US4] Write the conditions and input mappings in `src/stafett/_rules.py`
- [x] T022 [US4] Write publishing, matching and runtime triggers in `src/stafett/_engine.py`
- [ ] T023 [US4] Test events, triggers, chains and repeated events in `tests/test_events.py`

## Phase 7: User story 5, schedules (P2)

- [x] T024 [US5] Write the times in `src/stafett/_rules.py` and the schedules in `src/stafett/_engine.py`
- [ ] T025 [US5] Test times, missed times, pauses and changes of local time in `tests/test_schedules.py`

## Phase 8: User story 6, test without infrastructure (P3)

- [x] T026 [US6] Write `running_in_memory` and the shared test suites in `src/stafett/testing.py`
- [ ] T027 [US6] Run the shared suites on every supplied plugin in `tests/test_plugins.py`

## Phase 9: Several server processes and Redis

- [x] T028 Write the Redis delivery in `src/stafett/redis.py`
- [ ] T029 Test two servers on one PostgreSQL database, with both delivery methods and with deleted Redis data, in `tests/test_multiple_servers.py`
- [ ] T030 Test retention and statistics in `tests/test_operation.py`

## Phase 10: Example application

- [ ] T031 Write the existing part of the application (users, permissions, devices, deployments) in `examples/fleet/`
- [ ] T032 Integrate Stafett: tasks, triggers, schedules, permission function, page with live progress
- [ ] T033 Write the remote agent, which has no database access
- [ ] T034 Test the four use cases in `examples/fleet/tests/`
- [ ] T035 Validate the example in a browser and with an interrupted agent

## Phase 11: Documentation and review

- [ ] T036 Update `README.md`, `AGENTS.md`, `dev/knowledge/`, `dev/guides/` and `changelog/`
- [ ] T037 Write the decision records in `dev/adr/`
- [ ] T038 Review all changes with a separate agent and fix the findings
- [ ] T039 Write the implementation report

## Dependencies

- Phase 2 comes before every user story. User stories 2 to 5 need user story 1. Phase 9 needs user stories 1 and 4. Phase 10 needs all user stories.
- Tests T012 to T014, T017, T020, T023, T025 and T027 are independent of each other.

## Requirement coverage

| Requirements | Tasks |
| --- | --- |
| FR-001 to FR-007 | T006, T007, T008, T012, T013 |
| FR-008 to FR-011 | T008, T010, T013 |
| FR-012 to FR-016 | T008, T010, T014 |
| FR-017 to FR-024 | T021, T022, T023 |
| FR-025 to FR-028, FR-044 | T024, T025, T029 |
| FR-029 to FR-032 | T015, T016, T017, T018 |
| FR-033 to FR-036 | T019, T020, T030 |
| FR-037 to FR-041 | T005, T011, T020, T026, T027 |
| FR-042 | T004, T027, T029 |
| FR-043 | T031 to T035 |
