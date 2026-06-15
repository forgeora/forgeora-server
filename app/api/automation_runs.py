import time
import uuid
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, BackgroundTasks, HTTPException

from app.api.automation import get_session_db, sessions, save_session, cleanup_session_resources
from app.api.automation import replay_session_task  # will be updated to accept run_id


router = APIRouter()
logger = logging.getLogger(__name__)

# These endpoints implement "run results" CRUD used by the automation testing UI.
# Note: The current codebase stores "runs" directly inside the automation_sessions document.


def _get_or_init_runs_container(session_id: str) -> List[Dict[str, Any]]:
    sess = sessions.get(session_id)
    if not sess:
        # Not live in memory; callers should use DB-based logic instead.
        return []
    if not isinstance(sess.get("runs"), list):
        sess["runs"] = []
    return sess["runs"]


def _serialize_run(run: Dict[str, Any]) -> Dict[str, Any]:
    # Return shapes compatible with web-app/src/app/tools/automation-testing/types.ts
    return {
        "sessionId": run.get("sessionId"),
        "runId": run.get("runId"),
        "status": run.get("status"),
        "startedAt": run.get("startedAt"),
        "finishedAt": run.get("finishedAt"),
        "totalSteps": run.get("totalSteps"),
        "failedSteps": run.get("failedSteps"),
        "steps": run.get("steps") or [],
    }


@router.get("/{session_id}/runs")
async def list_runs(session_id: str):
    # Prefer live sessions in-memory; fallback to DB.
    sess = sessions.get(session_id)
    if sess:
        runs = sess.get("runs") or []
        return [_serialize_run(r) for r in runs]

    db_sess = await get_session_db(session_id)
    if not db_sess:
        raise HTTPException(status_code=404, detail="Session not found")

    runs = db_sess.get("runs") or []
    return [_serialize_run(r) for r in runs]


@router.get("/{session_id}/runs/{run_id}")
async def get_run(session_id: str, run_id: str):
    sess = sessions.get(session_id)
    runs: List[Dict[str, Any]] = []
    if sess:
        runs = sess.get("runs") or []
    else:
        db_sess = await get_session_db(session_id)
        if not db_sess:
            raise HTTPException(status_code=404, detail="Session not found")
        runs = db_sess.get("runs") or []

    for r in runs:
        if r.get("runId") == run_id:
            return _serialize_run(r)

    raise HTTPException(status_code=404, detail="Run not found")


@router.post("/{session_id}/runs")
async def create_run(session_id: str, background_tasks: BackgroundTasks, payload: Dict[str, Any]):
    # payload: { startedAt: number }
    started_at = payload.get("startedAt") or int(time.time() * 1000)

    # Ensure session exists
    if not (sessions.get(session_id) or await get_session_db(session_id)):
        raise HTTPException(status_code=404, detail="Session not found")

    run_id = uuid.uuid4().hex
    run = {
        "sessionId": session_id,
        "runId": run_id,
        "status": "running",
        "startedAt": started_at,
        "finishedAt": None,
        "totalSteps": 0,
        "failedSteps": 0,
        "steps": [],
    }

    # Persist into in-memory if live
    if session_id in sessions:
        _get_or_init_runs_container(session_id).insert(0, run)  # newest first
        await save_session(session_id)
    else:
        db_sess = await get_session_db(session_id)
        if not db_sess:
            raise HTTPException(status_code=404, detail="Session not found")
        existing = db_sess.get("runs") or []
        existing.insert(0, run)
        # persist via save_session by temporarily attaching to memory
        sessions[session_id] = {
            "session_id": session_id,
            "url": db_sess.get("url"),
            "status": db_sess.get("status"),
            "novnc_url": db_sess.get("novnc_url"),
            "events": db_sess.get("events") or [],
            "created_at": time.time(),
            "active_connections": [],
            "runs": existing,
        }
        await save_session(session_id)

    return {"runId": run_id, "startedAt": started_at}


@router.post("/{session_id}/runs/{run_id}/steps")
async def add_run_step(session_id: str, run_id: str, payload: Dict[str, Any]):
    # payload: RunStepRecord
    sess = sessions.get(session_id)
    if not sess:
        raise HTTPException(status_code=404, detail="Session not found")

    runs = sess.get("runs") or []
    run = None
    for r in runs:
        if r.get("runId") == run_id:
            run = r
            break

    if not run:
        raise HTTPException(status_code=404, detail="Run not found")

    steps = run.get("steps") or []
    idx = payload.get("index")
    if idx is None:
        raise HTTPException(status_code=400, detail="index is required")

    # Replace step with same index
    steps = [s for s in steps if s.get("index") != idx]
    steps.append(payload)
    steps.sort(key=lambda s: s.get("index", 0))

    # Update run summaries
    run["steps"] = steps
    run["totalSteps"] = len(steps)
    run["failedSteps"] = len([s for s in steps if s.get("status") == "failed"])

    await save_session(session_id)
    return {"message": "Step saved"}


# Replay uses existing replay_session_task. We only need to mark run status at the start/end.
@router.post("/{session_id}/replay")
async def replay_with_run(session_id: str, background_tasks: BackgroundTasks, payload: Dict[str, Any]):
    # payload: { runId: string }
    requested_run_id = payload.get("runId")

    session = sessions.get(session_id)
    if not session:
        db_sess = await get_session_db(session_id)
        if not db_sess:
            raise HTTPException(status_code=404, detail="Session not found")
        # Create minimal live session to replay
        sessions[session_id] = {
            "session_id": session_id,
            "url": db_sess.get("url"),
            "status": "replaying",
            "novnc_url": db_sess.get("novnc_url"),
            "events": db_sess.get("events") or [],
            "current_event_index": None,
            "created_at": time.time(),
            "active_connections": [],
            "runs": db_sess.get("runs") or [],
            "playwright": None,
            "browser": None,
            "context": None,
            "page": None,
            "screenshot_task": None,
        }
        session = sessions[session_id]
    else:
        session["status"] = "replaying"
        session["current_event_index"] = None
        session["novnc_url"] = session.get("novnc_url") or f"/api/automation-sessions/{session_id}/viewer"
        if "runs" not in session or not isinstance(session.get("runs"), list):
            session["runs"] = []

    # Ensure run exists for this replay; if UI didn't create it, create + attach now.
    run_id = requested_run_id
    if not run_id:
        run_id = uuid.uuid4().hex
        run = {
            "sessionId": session_id,
            "runId": run_id,
            "status": "running",
            "startedAt": int(time.time() * 1000),
            "finishedAt": None,
            "totalSteps": 0,
            "failedSteps": 0,
            "steps": [],
        }
        if "runs" not in session or not isinstance(session.get("runs"), list):
            session["runs"] = []
        session["runs"].insert(0, run)
        await save_session(session_id)

    # Attach run-step shells for every recorded step so client sees all indices immediately.
    # Session events include lifecycle events and "wait" steps; client step indices map to
    # the displayed grouped events, but here we at least create shells for each event index.
    events = session.get("events") or []

    steps_shell = []
    for idx, _evt in enumerate(events):
        # Each step shell defaults to pending.
        steps_shell.append({
            "stepId": f"{run_id}-{idx}",
            "index": idx,
            "status": "pending",
        })

    for r in (session.get("runs") or []):
        if r.get("runId") == run_id:
            r["status"] = "running"
            r["finishedAt"] = None
            r["startedAt"] = r.get("startedAt") or int(time.time() * 1000)
            r["steps"] = steps_shell
            r["totalSteps"] = len(steps_shell)
            r["failedSteps"] = 0
            break

    await cleanup_session_resources(session_id)

    # Start replay task (must pass run_id so replay can populate run-step results)
    background_tasks.add_task(replay_session_task, session_id, events, run_id)

    await save_session(session_id)
    return {"message": "Replay started", "runId": run_id}

