# Run Results during replay - TODO

## Goal
When replay runs, create/update run results automatically for every step.

## Current state
- `POST /api/automation-sessions/{session_id}/runs/{run_id}/steps` saves run step records.
- `POST /api/automation-sessions/{session_id}/replay` currently only updates session status; it does not write per-step results.

## Planned server change
1) Update `replay_session_task()` in `server-app/app/api/automation.py`.
2) Make it accept `run_id`.
3) While iterating `events` during replay:
   - for event_index i:
     - if event_type is one of `click`, `keypress`/`keydown`/`keyup`, `input`, `wheel` => status = `success`
     - otherwise => status = `success` by selected rule #1 (no failure)
   - set `startedAt`, `finishedAt`, `durationMs`.
   - persist into `sessions[session_id]['runs'][...]` (and Mongo via `save_session`).

## Note
Client expects `run.steps[*].index` to match the raw `session.events` index.

