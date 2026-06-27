import asyncio
import uuid
import time
import base64
import logging
import urllib.parse
import ipaddress
import socket
from datetime import datetime, timezone
from typing import Dict, List, Any
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, HTTPException, BackgroundTasks
from fastapi.responses import HTMLResponse, FileResponse
from playwright.async_api import async_playwright
from motor.motor_asyncio import AsyncIOMotorClient
from app.core.config import settings
from bson import ObjectId

def is_internal_ip(url_str: str) -> bool:
    try:
        parsed = urllib.parse.urlparse(url_str)
        hostname = parsed.hostname
        if not hostname:
            return True
        
        if hostname.lower() in ("localhost", "127.0.0.1", "::1", "0.0.0.0"):
            return True
        
        ip_info = socket.getaddrinfo(hostname, None)
        for item in ip_info:
            ip = item[4][0]
            if ip.startswith("[") and ip.endswith("]"):
                ip = ip[1:-1]
            ip_obj = ipaddress.ip_address(ip)
            if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local:
                return True
    except Exception:
        pass
    return False

async def route_ssrf_protection(route):
    url = route.request.url
    if is_internal_ip(url):
        logging.getLogger(__name__).warning(f"Blocking SSRF request to internal URL: {url}")
        await route.abort("blockedbyclient")
    else:
        await route.continue_()

router = APIRouter()
logger = logging.getLogger(__name__)

# MongoDB connectivity
client = AsyncIOMotorClient(settings.mongodb_url)
# motor will use the database name provided in the connection string, or default to 'forgeora'
db = client.get_default_database()
if db is None:
    db = client["forgeora"]

# In-memory sessions storage
# Each session: {
#   "session_id": str,
#   "url": str,
#   "status": str,
#   "novnc_url": str,
#   "events": list,
#   "created_at": float,
#   "active_connections": list[WebSocket],
#   "playwright": Playwright,
#   "browser": Browser,
#   "context": BrowserContext,
#   "page": Page,
#   "screenshot_task": asyncio.Task
# }
sessions: Dict[str, Dict[str, Any]] = {}

async def capture_milestone(session_id: str, page: Any, label: str):
    if db is None:
        return
    try:
        if not page or page.is_closed():
            return
        # Milestone screenshots are saved with higher quality for auditing
        screenshot = await page.screenshot(type="jpeg", quality=80)
        img_b64 = base64.b64encode(screenshot).decode("utf-8")
        milestone = {
            "session_id": session_id,
            "ts": time.time(),
            "label": label,
            "url": page.url,
            "data": f"data:image/jpeg;base64,{img_b64}"
        }
        res = await db.automation_milestones.insert_one(milestone)
        milestone_id = res.inserted_id
        await db.automation_sessions.update_one(
            {"session_id": session_id},
            {"$push": {"milestones": milestone_id}}
        )
    except Exception as e:
        logger.error(f"Failed to capture milestone for {session_id}: {e}")

async def capture_session_step(session_id: str, page: Any, event_type: str):
    session = sessions.get(session_id)
    if not session:
        return
    try:
        if not page or page.is_closed():
            return
        screenshot = await page.screenshot(type="jpeg", quality=80)
        img_b64 = base64.b64encode(screenshot).decode("utf-8")
        session["events"].append({
            "type": event_type,
            "ts": time.time(),
            "screenshot": f"data:image/jpeg;base64,{img_b64}"
        })
        await save_session(session_id)
    except Exception as e:
        logger.error(f"Failed to capture {event_type} step for {session_id}: {e}")


def clean_mongo_doc(doc: Any) -> Any:
    if isinstance(doc, list):
        return [clean_mongo_doc(x) for x in doc]
    if isinstance(doc, dict):
        cleaned = {}
        for k, v in doc.items():
            if isinstance(v, ObjectId):
                cleaned[k] = str(v)
            else:
                cleaned[k] = clean_mongo_doc(v)
        return cleaned
    if isinstance(doc, ObjectId):
        return str(doc)
    return doc

def serialize_session(session: Dict[str, Any]) -> Dict[str, Any]:
    res = {
        "sessionId": session["session_id"],
        "status": session["status"],
        "novncUrl": session["novnc_url"],
        "url": session["url"],
        "events": session["events"],
        "runs": session.get("runs") or [],
        "currentEventIndex": session.get("current_event_index"),
        "config": session.get("config", {})
    }
    if "milestones" in session:
        res["milestones"] = session["milestones"]
    return clean_mongo_doc(res)

async def save_session(session_id: str):
    session = sessions.get(session_id)
    if not session:
        return

    if db is None:
        return

    # Persist Playwright storage state (cookies, localStorage) to MongoDB
    # This allows resuming sessions with the same authentication/state
    storage_state = None
    if session.get("context"):
        try:
            storage_state = await session["context"].storage_state()
        except Exception:
            pass

    try:
        # 1. Save/upsert individual events into db.automation_events
        event_ids = []
        for event in session.get("events") or []:
            if isinstance(event, dict):
                event["session_id"] = session_id
                eid = event.get("_id")
                if eid:
                    if isinstance(eid, str):
                        eid = ObjectId(eid)
                        event["_id"] = eid
                    event_copy = {k: v for k, v in event.items() if k != "_id"}
                    await db.automation_events.update_one({"_id": eid}, {"$set": event_copy})
                else:
                    res = await db.automation_events.insert_one(event)
                    eid = res.inserted_id
                    event["_id"] = eid
                event_ids.append(eid)
            elif isinstance(event, ObjectId):
                event_ids.append(event)

        # 2. Save/upsert individual runs into db.automation_runs
        run_ids = []
        for run in session.get("runs") or []:
            if isinstance(run, dict):
                run["session_id"] = session_id
                rid = run.get("_id")
                if rid:
                    if isinstance(rid, str):
                        rid = ObjectId(rid)
                        run["_id"] = rid
                    run_copy = {k: v for k, v in run.items() if k != "_id"}
                    await db.automation_runs.update_one({"_id": rid}, {"$set": run_copy})
                else:
                    res = await db.automation_runs.insert_one(run)
                    rid = res.inserted_id
                    run["_id"] = rid
                run_ids.append(rid)
            elif isinstance(run, ObjectId):
                run_ids.append(run)

        # 2b. Save/upsert individual milestones if present
        milestone_ids = None
        if "milestones" in session:
            milestone_ids = []
            for milestone in session.get("milestones") or []:
                if isinstance(milestone, dict):
                    milestone["session_id"] = session_id
                    mid = milestone.get("_id")
                    if mid:
                        if isinstance(mid, str):
                            mid = ObjectId(mid)
                            milestone["_id"] = mid
                        milestone_copy = {k: v for k, v in milestone.items() if k != "_id"}
                        await db.automation_milestones.update_one({"_id": mid}, {"$set": milestone_copy})
                    else:
                        res = await db.automation_milestones.insert_one(milestone)
                        mid = res.inserted_id
                        milestone["_id"] = mid
                    milestone_ids.append(mid)
                elif isinstance(milestone, ObjectId):
                    milestone_ids.append(milestone)

            # Clean up orphaned milestones
            await db.automation_milestones.delete_many({
                "session_id": session_id,
                "_id": {"$nin": milestone_ids}
            })

        # 3. Clean up orphaned events and runs
        await db.automation_events.delete_many({
            "session_id": session_id,
            "_id": {"$nin": event_ids}
        })
        await db.automation_runs.delete_many({
            "session_id": session_id,
            "_id": {"$nin": run_ids}
        })

        created_at_val = session.get("created_at")
        # `created_at` should be a unix timestamp (float/int). If it's already a datetime, keep it.
        if isinstance(created_at_val, datetime):
            created_at_dt = created_at_val
        else:
            created_at_dt = datetime.fromtimestamp(created_at_val or time.time(), tz=timezone.utc)

        update_fields = {
            "url": session["url"],
            "status": session["status"],
            "novnc_url": session["novnc_url"],
            "events": event_ids,
            "runs": run_ids,
            "storage_state": storage_state,
            "config": session.get("config", {}),
            "updated_at": datetime.now(timezone.utc),
        }
        if milestone_ids is not None:
            update_fields["milestones"] = milestone_ids

        await db.automation_sessions.update_one(
            {"session_id": session_id},
            {
                "$set": update_fields,
                "$setOnInsert": {
                    "session_id": session_id,
                    "created_at": created_at_dt,
                },
            },
            upsert=True,
        )
    except Exception as e:
        logger.error(f"Failed to save session to DB: {e}")

async def get_session_db(session_id: str):
    if db is not None:
        try:
            doc = await db.automation_sessions.find_one({"session_id": session_id})
            if doc:
                # Populate events
                event_ids = doc.get("events") or []
                events_cursor = db.automation_events.find({"_id": {"$in": event_ids}})
                events_list = await events_cursor.to_list(length=None)
                events_map = {str(e["_id"]): e for e in events_list}
                populated_events = []
                for eid in event_ids:
                    eid_str = str(eid)
                    if eid_str in events_map:
                        populated_events.append(events_map[eid_str])
                doc["events"] = populated_events

                # Populate runs
                run_ids = doc.get("runs") or []
                runs_cursor = db.automation_runs.find({"_id": {"$in": run_ids}})
                runs_list = await runs_cursor.to_list(length=None)
                runs_map = {str(r["_id"]): r for r in runs_list}
                populated_runs = []
                for rid in run_ids:
                    rid_str = str(rid)
                    if rid_str in runs_map:
                        populated_runs.append(runs_map[rid_str])
                doc["runs"] = populated_runs

                # Populate milestones
                milestone_ids = doc.get("milestones") or []
                milestones_cursor = db.automation_milestones.find({"_id": {"$in": milestone_ids}})
                milestones_list = await milestones_cursor.to_list(length=None)
                milestones_map = {str(m["_id"]): m for m in milestones_list}
                populated_milestones = []
                for mid in milestone_ids:
                    mid_str = str(mid)
                    if mid_str in milestones_map:
                        populated_milestones.append(milestones_map[mid_str])
                doc["milestones"] = populated_milestones

                return doc
        except Exception as e:
            logger.error(f"Failed to get session from DB: {e}")
    return None

async def cleanup_session_resources(session_id: str):
    session = sessions.get(session_id)
    if not session:
        return
    
    # Cancel screenshot task
    task = session.get("screenshot_task")
    if task and not task.done():
        task.cancel()
        
    # Cancel scroll debounce task
    debounce_task = session.get("scroll_debounce_task")
    if debounce_task and not debounce_task.done():
        debounce_task.cancel()
        
    # Cancel typing debounce task
    typing_debounce_task = session.get("typing_debounce_task")
    if typing_debounce_task and not typing_debounce_task.done():
        typing_debounce_task.cancel()
        
    # Close playwright page/browser
    page = session.get("page")
    if page and not page.is_closed():
        try:
            await page.close()
        except Exception:
            pass
            
    context = session.get("context")
    if context:
        try:
            run_id = session.get("run_id")
            if run_id:
                artifact_dir = f"data/artifacts/{session_id}/{run_id}"
            else:
                artifact_dir = f"data/artifacts/{session_id}"
            import os
            os.makedirs(artifact_dir, exist_ok=True)
            await context.tracing.stop(path=f"{artifact_dir}/trace.zip")
            await context.close()
        except Exception:
            pass
            
    browser = session.get("browser")
    if browser:
        try:
            await browser.close()
        except Exception:
            pass
            
    pw = session.get("playwright")
    if pw:
        try:
            await pw.stop()
        except Exception:
            pass

async def screenshot_loop(session_id: str):
    try:
        while True:
            session = sessions.get(session_id)
            if not session or session["status"] not in ("recording", "replaying"):
                break
            
            page = session.get("page")
            if page and not page.is_closed():
                try:
                    # Capture screenshot
                    img = await page.screenshot(type="jpeg", quality=60)
                    
                    # Send to all connected websockets
                    closed_ws = []
                    for ws in session["active_connections"]:
                        try:
                            await ws.send_bytes(img)
                        except Exception:
                            closed_ws.append(ws)
                    
                    # Clean up disconnected WS
                    for ws in closed_ws:
                        if ws in session["active_connections"]:
                            session["active_connections"].remove(ws)
                except Exception as e:
                    logger.error(f"Screenshot capture error for {session_id}: {e}")
            
            await asyncio.sleep(0.4) # ~2.5 FPS is low CPU and highly responsive
    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"Screenshot loop error for {session_id}: {e}")

async def run_session(session_id: str, url: str):
    session = sessions.get(session_id)
    if not session:
        return
    
    if is_internal_ip(url):
        logger.error(f"Blocking navigation to internal IP in session {session_id}: {url}")
        session["status"] = "failed"
        await save_session(session_id)
        return

    try:
        pw = await async_playwright().start()
        session["playwright"] = pw
        
        config = session.get("config", {})
        browser_name = config.get("browserName", "chromium")
        
        if browser_name == "firefox":
            browser = await pw.firefox.launch(headless=True)
        elif browser_name == "webkit":
            browser = await pw.webkit.launch(headless=True)
        else:
            browser = await pw.chromium.launch(headless=True)
            
        session["browser"] = browser
        
        db_sess = await get_session_db(session_id)
        storage_state = db_sess.get("storage_state") if db_sess else None
        
        width = config.get("viewportWidth", 1280)
        height = config.get("viewportHeight", 800)
        ignore_https_errors = config.get("ignoreHTTPSErrors", False)
        user_agent = config.get("userAgent")
        geolocation = config.get("geolocation")
        permissions = ["geolocation"] if geolocation else []
        
        import os
        artifact_dir = f"data/artifacts/{session_id}"
        os.makedirs(artifact_dir, exist_ok=True)

        context = await browser.new_context(
            viewport={"width": width, "height": height},
            storage_state=storage_state,
            ignore_https_errors=ignore_https_errors,
            user_agent=user_agent,
            geolocation=geolocation,
            permissions=permissions,
            record_video_dir=artifact_dir,
            record_video_size={"width": width, "height": height}
        )
        session["context"] = context
        await context.tracing.start(screenshots=True, snapshots=True, sources=True)
        
        # Enable SSRF routing protection
        await context.route("**/*", route_ssrf_protection)
        
        page = await context.new_page()
        session["page"] = page

        # Track every navigation
        page.on("framenavigated", lambda frame: asyncio.create_task(capture_milestone(session_id, page, "navigation")) if frame == page.main_frame else None)
        
        # Navigate to target URL
        await page.goto(url)
        await capture_session_step(session_id, page, "session_start")

        session["status"] = "recording"
        await save_session(session_id)

        # Broadcast status to websockets
        for ws in session["active_connections"]:
            try:
                await ws.send_json({"type": "status", "status": "recording"})
            except Exception:
                pass

        # Start screenshot loop
        task = asyncio.create_task(screenshot_loop(session_id))
        session["screenshot_task"] = task
    except Exception as e:
        logger.error(f"Failed to start Playwright session {session_id}: {e}")
        session["status"] = "failed"
        await save_session(session_id)
        await cleanup_session_resources(session_id)

async def replay_session_task(session_id: str, events: List[Dict[str, Any]], run_id: str):
    session = sessions.get(session_id)
    if not session:
        return
    
    if is_internal_ip(session["url"]):
        logger.error(f"Blocking navigation to internal IP in replay session {session_id}: {session['url']}")
        session["status"] = "failed"
        await save_session(session_id)
        return

    try:
        pw = await async_playwright().start()
        session["playwright"] = pw
        
        config = session.get("config") if session else None
        if not config:
            db_sess = await get_session_db(session_id)
            config = db_sess.get("config", {}) if db_sess else {}
            
        browser_name = config.get("browserName", "chromium")
        
        if browser_name == "firefox":
            browser = await pw.firefox.launch(headless=True)
        elif browser_name == "webkit":
            browser = await pw.webkit.launch(headless=True)
        else:
            browser = await pw.chromium.launch(headless=True)
            
        session["browser"] = browser
        
        db_sess = await get_session_db(session_id)
        storage_state = db_sess.get("storage_state") if db_sess else None
        
        width = config.get("viewportWidth", 1280)
        height = config.get("viewportHeight", 800)
        ignore_https_errors = config.get("ignoreHTTPSErrors", False)
        user_agent = config.get("userAgent")
        geolocation = config.get("geolocation")
        permissions = ["geolocation"] if geolocation else []
        
        import os
        artifact_dir = f"data/artifacts/{session_id}/{run_id}"
        os.makedirs(artifact_dir, exist_ok=True)

        context = await browser.new_context(
            viewport={"width": width, "height": height},
            storage_state=storage_state,
            ignore_https_errors=ignore_https_errors,
            user_agent=user_agent,
            geolocation=geolocation,
            permissions=permissions,
            record_video_dir=artifact_dir,
            record_video_size={"width": width, "height": height}
        )
        session["context"] = context
        session["run_id"] = run_id
        await context.tracing.start(screenshots=True, snapshots=True, sources=True)
        
        # Enable SSRF routing protection
        await context.route("**/*", route_ssrf_protection)
        
        page = await context.new_page()
        session["page"] = page
        
        session["status"] = "replaying"
        await save_session(session_id)
        
        # Broadcast status to websockets
        for ws in session["active_connections"]:
            try:
                await ws.send_json({"type": "status", "status": "replaying"})
            except Exception:
                pass
                
        # Start screenshot loop
        task = asyncio.create_task(screenshot_loop(session_id))
        session["screenshot_task"] = task

        # Track every navigation during replay
        page.on("framenavigated", lambda frame: asyncio.create_task(capture_milestone(session_id, page, "navigation")) if frame == page.main_frame else None)
        
        # Monitor API/navigation request failures (4xx/5xx status codes)
        failed_responses = []

        def handle_response(response):
            try:
                if response.request.resource_type in ("fetch", "xhr", "document") and 400 <= response.status < 600:
                    failed_responses.append({
                        "url": response.url,
                        "status": response.status,
                        "method": response.request.method
                    })
            except Exception:
                pass

        page.on("response", handle_response)

        # Navigate to starting URL
        await page.goto(session["url"])
        await asyncio.sleep(2) # wait for page to stabilize
        
        # Replay events
        last_ts = None
        runs = session.get("runs") or []
        run_ref = next((r for r in runs if r.get("runId") == run_id), None)

        # Ensure we have a run object with a steps array to update.
        # If not present, do best-effort: populate by index with pending shells.
        if run_ref is not None and not isinstance(run_ref.get("steps"), list):
            run_ref["steps"] = []

        for event_index, event in enumerate(events):
            if session["status"] != "replaying":
                break
                
            event_type = event.get("type")
            session["current_event_index"] = event_index
            ts = event.get("ts")
            
            if event_type not in ("session_start", "session_stop"):
                # Add realistic delay if timestamp is present
                if last_ts is not None and ts is not None:
                    delay = ts - last_ts
                    await asyncio.sleep(min(max(delay, 0.2), 3.0))
                else:
                    await asyncio.sleep(1.0)
                
            last_ts = ts
            
            step_updated = False
            step_ref = None
            if run_ref is not None:
                steps = run_ref.get("steps") or []
                if event_index < len(steps):
                    step_ref = steps[event_index]
                else:
                    # Extend steps array so index aligns with event_index
                    # (client mapping uses raw session event index)
                    while len(steps) < event_index:
                        steps.append({
                            "stepId": f"{run_id}-{len(steps)}",
                            "index": len(steps),
                            "status": "pending",
                        })
                    # add current placeholder
                    steps.append({
                        "stepId": f"{run_id}-{event_index}",
                        "index": event_index,
                        "status": "pending",
                    })
                    run_ref["steps"] = steps
                    step_ref = steps[event_index]

            started_at = time.time()
            failed_responses.clear()
            try:
                if event_type in ("session_start", "session_stop"):
                    pass # Lifecycle events automatically succeed without Playwright action
                elif event_type == "click":
                    selector = event.get("selector") or event.get("element", {}).get("selector")
                    x = event.get("x")
                    y = event.get("y")
                    
                    if selector:
                        # Attempt selector click with wait. If it fails, raise exception to halt execution.
                        await page.wait_for_selector(selector, state="visible", timeout=3000)
                        await page.click(selector, timeout=3000)
                        logger.info(f"Successfully replayed click via selector: {selector}")
                    elif x is not None and y is not None:
                        # Only fall back to coordinates if no selector is present
                        await page.mouse.move(x, y)
                        for ws in session["active_connections"]:
                            try:
                                await ws.send_json({"type": "replay_pointer", "x": x, "y": y})
                            except Exception:
                                pass
                        await page.mouse.click(x, y)
                        # Capture milestone if the clicked element was a submit button
                        el_info = event.get("element", {})
                        if el_info.get("type") == "submit":
                            asyncio.create_task(capture_milestone(session_id, page, "submit_click_replay"))
                elif event_type in ("keypress", "keydown", "keyup"):
                    key = event.get("key")
                    if key:
                        await page.keyboard.press(key)
                elif event_type == "input":
                    val = event.get("key")
                    if val:
                        await page.keyboard.type(val)
                elif event_type == "wheel":
                    dx = event.get("deltaX", 0)
                    dy = event.get("deltaY", 0)
                    await page.mouse.wheel(dx, dy)
                elif event_type == "assert_text":
                    sel = event.get("selector") or event.get("element", {}).get("selector")
                    expected = event.get("expectedValue", "")
                    if sel:
                        await page.wait_for_selector(sel, state="visible", timeout=3000)
                        text = await page.locator(sel).text_content()
                        text = text.strip() if text else ""
                        if expected not in text:
                            raise AssertionError(f"Text assertion failed: expected '{expected}' to be in '{text}'")
                    else:
                        raise AssertionError("Text assertion failed: No selector provided")
                elif event_type == "assert_url":
                    expected = event.get("expectedValue", "")
                    current_url = page.url
                    if expected not in current_url:
                        raise AssertionError(f"URL assertion failed: expected '{expected}' to be in '{current_url}'")
                
                # Check for 4xx or 5xx API or page failures triggered by the interaction
                is_submission_candidate = False
                if event_type == "click":
                    is_submission_candidate = True
                elif event_type in ("keypress", "keydown") and event.get("key") == "Enter":
                    is_submission_candidate = True
                
                if is_submission_candidate:
                    # Wait briefly to let network requests resolve
                    await asyncio.sleep(1.5)
                
                if failed_responses:
                    err_msg = ", ".join([f"{r['method']} {r['url']} failed with status {r['status']}" for r in failed_responses])
                    raise Exception(f"API/Navigation Error: {err_msg}")
            except Exception as e:
                logger.error(f"Error replaying event {event}: {e}")
                # Mark run step as failed
                if step_ref is not None:
                    step_ref["status"] = "failed"
                    step_ref["errorStack"] = str(e)
                    step_ref["message"] = str(e)
                    step_ref["startedAt"] = step_ref.get("startedAt") or int(started_at * 1000)
                    step_ref["finishedAt"] = int(time.time() * 1000)
                    step_ref["durationMs"] = int((step_ref["finishedAt"] - step_ref["startedAt"]))
                    
                    # Capture failure screenshot
                    try:
                        if page and not page.is_closed():
                            screenshot = await page.screenshot(type="jpeg", quality=60)
                            img_b64 = base64.b64encode(screenshot).decode("utf-8")
                            step_ref["screenshotOnFailure"] = f"data:image/jpeg;base64,{img_b64}"
                    except Exception as ss_err:
                        logger.error(f"Failed to capture screenshot on failure: {ss_err}")

                    step_updated = True

                    # Update run summaries
                    steps = run_ref.get("steps") or []
                    run_ref["totalSteps"] = len(steps)
                    run_ref["failedSteps"] = len([s for s in steps if s.get("status") == "failed"])
                    run_ref["status"] = "failed"
                    run_ref["finishedAt"] = int(time.time() * 1000)
                    break
            else:
                # No exception: mark run step as success (rule #1)
                if step_ref is not None:
                    finished_at = int(time.time() * 1000)
                    started_raw = step_ref.get("startedAt")
                    started_ms = (
                        int(started_raw.timestamp() * 1000)
                        if hasattr(started_raw, "timestamp")
                        else (int(started_raw) if started_raw is not None else int(started_at * 1000))
                    )
                    step_ref["status"] = "success"
                    step_ref["message"] = step_ref.get("message") or None
                    step_ref["startedAt"] = started_ms
                    step_ref["finishedAt"] = finished_at
                    step_ref["durationMs"] = int(finished_at - started_ms)
                    step_updated = True

                    steps = run_ref.get("steps") or []
                    run_ref["totalSteps"] = len(steps)
                    run_ref["failedSteps"] = len([s for s in steps if s.get("status") == "failed"])

            finally:
                # Persist after each step update so UI can show progress.
                if step_updated and run_ref is not None:
                    await save_session(session_id)

        session["current_event_index"] = None
        # Set session status based on run outcome
        if run_ref:
            if run_ref.get("status") != "failed":
                run_ref["status"] = "completed"
                run_ref["finishedAt"] = int(time.time() * 1000)
                session["status"] = "done"
            else:
                session["status"] = "failed"
        else:
            session["status"] = "done"
            
        await save_session(session_id)
        
    except Exception as e:
        logger.error(f"Failed to replay session {session_id}: {e}")
        session["current_event_index"] = None
        session["status"] = "failed"
        await save_session(session_id)
    finally:
        await cleanup_session_resources(session_id)

@router.post("")
async def create_session(payload: Dict[str, Any], background_tasks: BackgroundTasks):
    url = payload.get("url")
    if not url:
        raise HTTPException(status_code=400, detail="URL is required")
        
    if not (url.startswith("http://") or url.startswith("https://")):
        url = "https://" + url

    session_id = uuid.uuid4().hex
    novnc_url = f"/api/automation-sessions/{session_id}/viewer"
    
    sessions[session_id] = {
        "session_id": session_id,
        "url": url,
        "status": "starting",
        "novnc_url": novnc_url,
        "events": [],
        "current_event_index": None,
        "created_at": time.time(),
        "active_connections": [],
        "playwright": None,
        "browser": None,
        "context": None,
        "page": None,
        "screenshot_task": None,
        "scroll_debounce_task": None,
        "typing_debounce_task": None,
        "config": payload.get("config", {})
    }
    
    await save_session(session_id)
    background_tasks.add_task(run_session, session_id, url)
    
    return serialize_session(sessions[session_id])

@router.get("")
async def list_sessions(page: int = 1, limit: int = 10):
    all_sessions = []
    total = 0
    pages = 1
    if db is not None:
        try:
            total = await db.automation_sessions.count_documents({})
            import math
            pages = math.ceil(total / limit) if total > 0 else 1
            
            # Database is the primary registry
            cursor = db.automation_sessions.find(
                projection={"events": 0, "storage_state": 0, "milestones": 0, "runs": 0}
            ).sort("created_at", -1).skip((page - 1) * limit).limit(limit)
            
            async for doc in cursor:
                session_id = doc["session_id"]
                mem_session = sessions.get(session_id)
                
                all_sessions.append({
                    "sessionId": session_id,
                    "url": mem_session["url"] if mem_session else doc["url"],
                    "status": mem_session["status"] if mem_session else doc["status"],
                    "novncUrl": doc["novnc_url"],
                    "createdAt": doc["created_at"].timestamp() if isinstance(doc.get("created_at"), datetime) else doc.get("created_at", 0),
                    "isLive": mem_session is not None
                })
        except Exception as e:
            logger.error(f"Failed to list sessions from DB: {e}")
    return {
        "sessions": all_sessions,
        "total": total,
        "page": page,
        "limit": limit,
        "pages": pages
    }

@router.get("/{session_id}")
async def get_session(session_id: str, summary: bool = False):
    session = sessions.get(session_id)
    if not session:
        db_sess = await get_session_db(session_id)
        if db_sess:
            if summary:
                events_list = db_sess.get("events") or []
                runs_list = db_sess.get("runs") or []
                return {
                    "sessionId": db_sess["session_id"],
                    "status": db_sess["status"],
                    "novncUrl": db_sess["novnc_url"],
                    "url": db_sess["url"],
                    "eventsCount": len(events_list),
                    "runsCount": len(runs_list),
                    "runsFailedCount": len([r for r in runs_list if r.get("status") == "failed"]),
                    "currentEventIndex": None
                }
            res = {
                "sessionId": db_sess["session_id"],
                "status": db_sess["status"],
                "novncUrl": db_sess["novnc_url"],
                "url": db_sess["url"],
                "events": db_sess["events"],
                "runs": db_sess.get("runs") or [],
                "currentEventIndex": None,
                "config": db_sess.get("config", {})
            }
            if "milestones" in db_sess:
                res["milestones"] = db_sess["milestones"]
            return clean_mongo_doc(res)
        raise HTTPException(status_code=404, detail="Session not found")
        
    if summary:
        events_list = session["events"]
        runs_list = session.get("runs") or []
        return {
            "sessionId": session["session_id"],
            "status": session["status"],
            "novncUrl": session["novnc_url"],
            "url": session["url"],
            "eventsCount": len(events_list),
            "runsCount": len(runs_list),
            "runsFailedCount": len([r for r in runs_list if r.get("status") == "failed"]),
            "currentEventIndex": session.get("current_event_index")
        }
    return serialize_session(session)

@router.patch("/{session_id}")
async def update_session(session_id: str, payload: Dict[str, Any]):
    new_events = payload.get("events")
    if new_events is None:
        raise HTTPException(status_code=400, detail="Events field is required")

    # Update in-memory if session is live
    if session_id in sessions:
        sessions[session_id]["events"] = new_events
        # Persist change to DB via existing helper
        await save_session(session_id)
    else:
        # If session is not in memory, update DB cleanly using save_session
        db_sess = await get_session_db(session_id)
        if not db_sess:
            raise HTTPException(status_code=404, detail="Session not found")
        
        sessions[session_id] = {
            "session_id": session_id,
            "url": db_sess.get("url"),
            "status": db_sess.get("status"),
            "novnc_url": db_sess.get("novnc_url"),
            "events": new_events,
            "runs": db_sess.get("runs") or [],
            "created_at": db_sess.get("created_at") or time.time(),
            "active_connections": [],
            "config": db_sess.get("config", {})
        }
        try:
            await save_session(session_id)
        finally:
            if session_id in sessions:
                del sessions[session_id]

    return {"message": "Session updated successfully"}

@router.post("/{session_id}/stop")
async def stop_session(session_id: str):
    session = sessions.get(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    if session["status"] == "recording":
        await capture_session_step(session_id, session.get("page"), "session_stop")

    session["current_event_index"] = None
    session["status"] = "done"
    await save_session(session_id)
    await cleanup_session_resources(session_id)
    
    # Broadcast status
    for ws in session["active_connections"]:
        try:
            await ws.send_json({"type": "status", "status": "done"})
        except Exception:
            pass
            
    return {"message": "Session stopped successfully"}

@router.post("/{session_id}/replay")
async def replay_session(session_id: str, background_tasks: BackgroundTasks):
    session = sessions.get(session_id)
    events = []
    url = ""
    config = {}
    
    if session:
        events = session["events"]
        url = session["url"]
        config = session.get("config", {})
        await cleanup_session_resources(session_id)
    else:
        db_sess = await get_session_db(session_id)
        if not db_sess:
            raise HTTPException(status_code=404, detail="Session not found")
        events = db_sess.get("events", [])
        url = db_sess.get("url", "")
        config = db_sess.get("config", {})
        
    novnc_url = f"/api/automation-sessions/{session_id}/viewer"
    sessions[session_id] = {
        "session_id": session_id,
        "url": url,
        "status": "replaying",
        "novnc_url": novnc_url,
        "events": events,
        "current_event_index": None,
        "created_at": time.time(),
        "active_connections": [],
        "playwright": None,
        "browser": None,
        "context": None,
        "page": None,
        "screenshot_task": None,
        "scroll_debounce_task": None,
        "typing_debounce_task": None,
        "config": config
    }
    
    await save_session(session_id)
    background_tasks.add_task(replay_session_task, session_id, events, uuid.uuid4().hex)
    return {"message": "Replay started"}

@router.get("/{session_id}/viewer", response_class=HTMLResponse)
async def get_viewer(session_id: str):
    session = sessions.get(session_id)
    url = ""
    status = "idle"
    config = {}
    if session:
        url = session["url"]
        status = session["status"]
        config = session.get("config", {})
    else:
        db_sess = await get_session_db(session_id)
        if db_sess:
            url = db_sess["url"]
            status = db_sess["status"]
            config = db_sess.get("config", {})
        else:
            raise HTTPException(status_code=404, detail="Session not found")
            
    width = config.get("viewportWidth", 1280)
    height = config.get("viewportHeight", 800)
            
    html_content = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Automation Testing Viewer</title>
  <style>
    body {
      margin: 0;
      padding: 0;
      background-color: #0f172a;
      color: #f1f5f9;
      font-family: system-ui, -apple-system, sans-serif;
      overflow: hidden;
      display: flex;
      flex-direction: column;
      height: 100vh;
      width: 100vw;
    }
    header {
      background-color: #1e293b;
      padding: 8px 16px;
      display: flex;
      align-items: center;
      gap: 12px;
      border-bottom: 1px solid #334155;
      font-size: 14px;
    }
    .status-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background-color: #ef4444;
      animation: pulse 1.5s infinite;
    }
    .status-dot.disconnected {
      background-color: #64748b;
      animation: none;
    }
    .status-dot.replaying {
      background-color: #3b82f6;
    }
    @keyframes pulse {
      0% { opacity: 0.4; }
      50% { opacity: 1; }
      100% { opacity: 0.4; }
    }
    .url-bar {
      flex: 1;
      background-color: #0f172a;
      border: 1px solid #334155;
      border-radius: 6px;
      padding: 4px 12px;
      font-family: monospace;
      color: #94a3b8;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .badge {
      padding: 2px 8px;
      border-radius: 4px;
      font-size: 11px;
      font-weight: 600;
      text-transform: uppercase;
    }
    .badge.recording { background-color: #fee2e2; color: #991b1b; }
    .badge.replaying { background-color: #dbeafe; color: #1e40af; }
    .badge.conn { background-color: #dcfce7; color: #166534; }
    .badge.conn.dis { background-color: #f1f5f9; color: #475569; }
    
    .screen-container {
      flex: 1;
      position: relative;
      background-color: #020617;
      display: flex;
      justify-content: center;
      align-items: center;
      overflow: auto;
    }
    canvas {
      box-shadow: 0 10px 25px -5px rgba(0, 0, 0, 0.5);
      cursor: crosshair;
      max-width: 100%;
      max-height: 100%;
      object-fit: contain;
    }
    canvas:focus {
      outline: none;
      box-shadow: 0 0 0 2px #3b82f6;
    }
    .replay-pointer {
      position: absolute;
      z-index: 6;
      width: 12px;
      height: 12px;
      border-radius: 999px;
      background: #2563eb;
      border: 2px solid white;
      box-shadow: 0 1px 4px rgba(15, 23, 42, 0.8);
      opacity: 0;
      pointer-events: none;
      transform: translate(-50%, -50%);
    }
    .replay-pointer.tap {
      animation: replay-tap 700ms ease-out;
    }
    .replay-pointer::after {
      content: "";
      position: absolute;
      inset: -2px;
      border: 2px solid #60a5fa;
      border-radius: inherit;
    }
    @keyframes replay-tap {
      0% { opacity: 1; transform: translate(-50%, -50%) scale(0.75); }
      35% { opacity: 1; transform: translate(-50%, -50%) scale(1); }
      100% { opacity: 0; transform: translate(-50%, -50%) scale(3); }
    }
    .loading-overlay {
      position: absolute;
      inset: 0;
      background-color: rgba(2, 6, 23, 0.8);
      display: flex;
      flex-direction: column;
      justify-content: center;
      align-items: center;
      gap: 16px;
      z-index: 10;
      transition: opacity 0.3s ease;
    }
    .spinner {
      width: 40px;
      height: 40px;
      border: 4px solid #334155;
      border-top-color: #3b82f6;
      border-radius: 50%;
      animation: spin 1s linear infinite;
    }
    @keyframes spin {
      to { transform: rotate(360deg); }
    }
    .hidden {
      opacity: 0;
      pointer-events: none;
    }
  </style>
</head>
<body>
  <header>
    <div id="statusDot" class="status-dot"></div>
    <div class="url-bar" id="urlBar">Loading...</div>
    <span id="stateBadge" class="badge">Session</span>
    <span id="connBadge" class="badge conn dis">Connecting</span>
  </header>
  <div id="screenContainer" class="screen-container">
    <div id="loadingOverlay" class="loading-overlay">
      <div class="spinner"></div>
      <div id="loadingText">Initializing session...</div>
    </div>
    <canvas id="vncCanvas" width="{{ viewport_width }}" height="{{ viewport_height }}" tabindex="0"></canvas>
    <div id="replayPointer" class="replay-pointer" aria-hidden="true"></div>
  </div>

  <script>
    const sessionId = "{{ session_id }}";
    const targetUrl = "{{ target_url }}";
    const initialStatus = "{{ initial_status }}";
    
    const urlBar = document.getElementById("urlBar");
    const statusDot = document.getElementById("statusDot");
    const stateBadge = document.getElementById("stateBadge");
    const connBadge = document.getElementById("connBadge");
    const loadingOverlay = document.getElementById("loadingOverlay");
    const loadingText = document.getElementById("loadingText");
    const screenContainer = document.getElementById("screenContainer");
    const canvas = document.getElementById("vncCanvas");
    const replayPointer = document.getElementById("replayPointer");
    const ctx = canvas.getContext("2d");

    urlBar.textContent = targetUrl;
    
    function updateStateUI(status) {
      stateBadge.textContent = status;
      stateBadge.className = "badge " + (status === "recording" ? "recording" : status === "replaying" ? "replaying" : "");
      statusDot.className = "status-dot " + (status === "recording" ? "" : status === "replaying" ? "replaying" : "disconnected");
    }
    updateStateUI(initialStatus);

    function showReplayPointer(x, y) {
      const canvasRect = canvas.getBoundingClientRect();
      const containerRect = screenContainer.getBoundingClientRect();
      replayPointer.style.left = `${canvasRect.left - containerRect.left + screenContainer.scrollLeft + (x / canvas.width) * canvasRect.width}px`;
      replayPointer.style.top = `${canvasRect.top - containerRect.top + screenContainer.scrollTop + (y / canvas.height) * canvasRect.height}px`;
      replayPointer.classList.remove("tap");
      void replayPointer.offsetWidth;
      replayPointer.classList.add("tap");
    }

    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${protocol}//${window.location.host}/api/automation-sessions/${sessionId}/ws`;
    let ws = null;
    let reconnectTimeout = null;

    function connect() {
      if (reconnectTimeout) {
        clearTimeout(reconnectTimeout);
        reconnectTimeout = null;
      }
      
      ws = new WebSocket(wsUrl);
      ws.binaryType = "blob";

      ws.onopen = () => {
        connBadge.textContent = "Connected";
        connBadge.className = "badge conn";
        loadingText.textContent = "Waiting for screen stream...";
      };

      ws.onclose = () => {
        connBadge.textContent = "Reconnecting...";
        connBadge.className = "badge conn dis animate-pulse";
        statusDot.classList.add("disconnected");
        loadingOverlay.classList.remove("hidden");
        loadingText.textContent = "Stream disconnected. Reconnecting in 2 seconds...";
        
        reconnectTimeout = setTimeout(connect, 2000);
      };

      ws.onerror = (err) => {
        console.error("WebSocket error:", err);
      };

      ws.onmessage = async (event) => {
        if (event.data instanceof Blob) {
          loadingOverlay.classList.add("hidden");
          
          const blob = event.data;
          const url = URL.createObjectURL(blob);
          const img = new Image();
          img.onload = () => {
            if (canvas.width !== img.width || canvas.height !== img.height) {
              canvas.width = img.width;
              canvas.height = img.height;
            }
            ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
            URL.revokeObjectURL(url);
          };
          img.src = url;
        } else {
          try {
            const msg = JSON.parse(event.data);
            if (msg.type === "status") {
              updateStateUI(msg.status);
            } else if (msg.type === "replay_pointer") {
              showReplayPointer(msg.x, msg.y);
            }
          } catch(e) {
            console.error(e);
          }
        }
      };
    }

    connect();

    canvas.addEventListener("click", (e) => {
      const rect = canvas.getBoundingClientRect();
      const x = (e.clientX - rect.left) * (canvas.width / rect.width);
      const y = (e.clientY - rect.top) * (canvas.height / rect.height);
      
      canvas.focus();
      
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: "click", x: x, y: y }));
      }
    });

    canvas.addEventListener("keydown", (e) => {
      if (["Space", "ArrowUp", "ArrowDown", "ArrowLeft", "ArrowRight", "Tab", "Backspace"].includes(e.key)) {
        e.preventDefault();
      }
      
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: "keypress", key: e.key }));
      }
    });

    canvas.addEventListener("wheel", (e) => {
      e.preventDefault();
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ 
          type: "wheel", 
          deltaX: e.deltaX, 
          deltaY: e.deltaY 
        }));
      }
    }, { passive: false });
  </script>
</body>
</html>
"""
    html_content = html_content.replace("{{ session_id }}", session_id)
    html_content = html_content.replace("{{ target_url }}", url)
    html_content = html_content.replace("{{ initial_status }}", status)
    html_content = html_content.replace("{{ viewport_width }}", str(width))
    html_content = html_content.replace("{{ viewport_height }}", str(height))
    
    return HTMLResponse(content=html_content)

@router.get("/{session_id}/video")
async def get_session_video(session_id: str):
    import os
    artifact_dir = f"data/artifacts/{session_id}"
    if not os.path.exists(artifact_dir):
        raise HTTPException(status_code=404, detail="Artifacts not found")
    
    for root, dirs, files in os.walk(artifact_dir):
        for file in files:
            if file.endswith(".webm"):
                return FileResponse(os.path.join(root, file), media_type="video/webm")
    raise HTTPException(status_code=404, detail="Video not found")

@router.get("/{session_id}/trace")
async def get_session_trace(session_id: str):
    import os
    trace_path = f"data/artifacts/{session_id}/trace.zip"
    if not os.path.exists(trace_path):
        raise HTTPException(status_code=404, detail="Trace not found")
    return FileResponse(trace_path, media_type="application/zip", filename=f"{session_id}_trace.zip")

@router.get("/{session_id}/runs/{run_id}/video")
async def get_run_video(session_id: str, run_id: str):
    import os
    artifact_dir = f"data/artifacts/{session_id}/{run_id}"
    if not os.path.exists(artifact_dir):
        raise HTTPException(status_code=404, detail="Artifacts not found")
    
    for root, dirs, files in os.walk(artifact_dir):
        for file in files:
            if file.endswith(".webm"):
                return FileResponse(os.path.join(root, file), media_type="video/webm")
    raise HTTPException(status_code=404, detail="Video not found")

@router.get("/{session_id}/runs/{run_id}/trace")
async def get_run_trace(session_id: str, run_id: str):
    import os
    trace_path = f"data/artifacts/{session_id}/{run_id}/trace.zip"
    if not os.path.exists(trace_path):
        raise HTTPException(status_code=404, detail="Trace not found")
    return FileResponse(trace_path, media_type="application/zip", filename=f"{run_id}_trace.zip")

@router.websocket("/{session_id}/ws")
async def websocket_endpoint(websocket: WebSocket, session_id: str):
    await websocket.accept()
    session = sessions.get(session_id)
    if not session:
        db_sess = await get_session_db(session_id)
        if db_sess:
            sessions[session_id] = {
                "session_id": session_id,
                "url": db_sess["url"],
                "status": db_sess["status"],
                "novnc_url": db_sess["novnc_url"],
                "events": db_sess.get("events", []),
                "current_event_index": None,
                "created_at": db_sess.get("created_at", time.time()),
                "active_connections": [],
                "playwright": None,
                "browser": None,
                "context": None,
                "page": None,
                "screenshot_task": None,
                "scroll_debounce_task": None,
                "typing_debounce_task": None,
                "config": db_sess.get("config", {})
            }
            session = sessions[session_id]
        else:
            await websocket.close(code=1008, reason="Session not found")
            return
            
    session["active_connections"].append(websocket)
    
    try:
        await websocket.send_json({"type": "status", "status": session["status"]})
        
        # Send initial screenshot if available
        page = session.get("page")
        if page and not page.is_closed():
            try:
                img = await page.screenshot(type="jpeg", quality=60)
                await websocket.send_bytes(img)
            except Exception:
                pass
        
        while True:
            data = await websocket.receive_json()
            event_type = data.get("type")
            
            page = session.get("page")
            if page and not page.is_closed() and session["status"] == "recording":
                event_record = {
                    "type": event_type,
                    "ts": time.time()
                }
                has_executed = False
                is_grouped_update = False
                
                try:
                    if event_type == "click":
                        x = data.get("x")
                        y = data.get("y")
                        if x is not None and y is not None:
                            element_info = None
                            try:
                                element_info = await page.evaluate("""
                                    ([x, y]) => {
                                        const el = document.elementFromPoint(x, y);
                                        if (!el) return null;
                                        
                                        function generateCSSSelector(element) {
                                            if (element.id) {
                                                return `#${CSS.escape(element.id)}`;
                                            }
                                            const path = [];
                                            let current = element;
                                            while (current && current.nodeType === Node.ELEMENT_NODE) {
                                                let selector = current.nodeName.toLowerCase();
                                                if (current.className) {
                                                    const firstClass = current.className.trim().split(/\s+/)[0];
                                                    if (firstClass) {
                                                        selector += `.${CSS.escape(firstClass)}`;
                                                    }
                                                }
                                                let parent = current.parentNode;
                                                if (parent && parent.nodeType === Node.ELEMENT_NODE) {
                                                    const siblings = Array.from(parent.children).filter(
                                                        child => child.nodeName === current.nodeName
                                                    );
                                                    if (siblings.length > 1) {
                                                        const index = siblings.indexOf(current) + 1;
                                                        selector += `:nth-of-type(${index})`;
                                                    }
                                                }
                                                path.unshift(selector);
                                                current = current.parentNode;
                                            }
                                            return path.join(" > ");
                                        }

                                        let target = el;
                                        while (target && target !== document.body) {
                                            const tag = target.tagName.toUpperCase();
                                            if (tag === 'A' || tag === 'BUTTON' || target.getAttribute('role') === 'button' || target.onclick) {
                                                return {
                                                    tagName: tag,
                                                    text: (target.innerText || target.textContent || '').trim().substring(0, 100),
                                                    id: target.id || '',
                                                    className: target.className || '',
                                                    href: target.getAttribute('href') || '',
                                                    type: target.type || '',
                                                    selector: generateCSSSelector(target)
                                                };
                                            }
                                            target = target.parentElement;
                                        }
                                        return {
                                            tagName: el.tagName.toUpperCase(),
                                            text: (el.innerText || el.textContent || '').trim().substring(0, 100),
                                            id: el.id || '',
                                            className: el.className || '',
                                            type: el.type || '',
                                            selector: generateCSSSelector(el)
                                        };
                                    }
                                """, [x, y])
                            except Exception as eval_err:
                                logger.error(f"Error evaluating element info: {eval_err}")

                            await page.mouse.click(x, y)
                            event_record["x"] = x
                            event_record["y"] = y
                            if element_info:
                                event_record["element"] = element_info
                                event_record["selector"] = element_info.get("selector")
                                # If it's a submit button, capture milestone
                                if element_info.get("type") == "submit":
                                    asyncio.create_task(capture_milestone(session_id, page, "submit_click"))
                            has_executed = True
                            
                    elif event_type == "keypress":
                        key = data.get("key")
                        if key:
                            await page.keyboard.press(key)
                            
                            # Ignore modifier keys so they don't corrupt the typing flow or form separate steps
                            is_modifier = key in ("Shift", "Control", "Alt", "Meta", "CapsLock", "AltGraph", "Tab", "Enter", "Escape")
                            if is_modifier:
                                has_executed = False
                            else:
                                # Check active element to see if user is typing in a text field
                                active_el_info = None
                                try:
                                    active_el_info = await page.evaluate("""
                                        () => {
                                            const el = document.activeElement;
                                            if (!el) return null;
                                            
                                            function generateCSSSelector(element) {
                                                if (element.id) {
                                                    return `#${CSS.escape(element.id)}`;
                                                }
                                                const path = [];
                                                let current = element;
                                                while (current && current.nodeType === Node.ELEMENT_NODE) {
                                                    let selector = current.nodeName.toLowerCase();
                                                    if (current.className) {
                                                        const firstClass = current.className.trim().split(/\s+/)[0];
                                                        if (firstClass) {
                                                            selector += `.${CSS.escape(firstClass)}`;
                                                        }
                                                    }
                                                    let parent = current.parentNode;
                                                    if (parent && parent.nodeType === Node.ELEMENT_NODE) {
                                                        const siblings = Array.from(parent.children).filter(
                                                            child => child.nodeName === current.nodeName
                                                        );
                                                        if (siblings.length > 1) {
                                                            const index = siblings.indexOf(current) + 1;
                                                            selector += `:nth-of-type(${index})`;
                                                        }
                                                    }
                                                    path.unshift(selector);
                                                    current = current.parentNode;
                                                }
                                                return path.join(" > ");
                                            }

                                            const tag = el.tagName.toUpperCase();
                                            if (tag === 'INPUT' || tag === 'TEXTAREA' || el.isContentEditable) {
                                                return {
                                                    tagName: tag,
                                                    id: el.id || '',
                                                    className: el.className || '',
                                                    type: el.type || '',
                                                    selector: generateCSSSelector(el)
                                                };
                                            }
                                            return null;
                                        }
                                    """)
                                except Exception as eval_err:
                                    logger.error(f"Error evaluating active element: {eval_err}")

                                # Grouping/optimizing logic for typing in the same input box
                                is_printable = len(key) == 1
                                is_backspace = key == "Backspace"
                                last_event = session["events"][-1] if session["events"] else None
                                
                                should_group = (
                                    active_el_info is not None 
                                    and (is_printable or is_backspace)
                                    and last_event is not None
                                    and last_event.get("type") in ("input", "keypress")
                                    and (last_event.get("selector") == active_el_info["selector"] or last_event.get("element", {}).get("selector") == active_el_info["selector"])
                                )

                                if should_group:
                                    last_event["type"] = "input"
                                    last_event["ts"] = time.time()
                                    if is_printable:
                                        last_event["key"] = last_event.get("key", "") + key
                                    elif is_backspace:
                                        if last_event.get("key"):
                                            last_event["key"] = last_event["key"][:-1]
                                    event_record = last_event
                                else:
                                    event_record["key"] = key
                                    # Populate element info for non-grouped typing start step
                                    if active_el_info:
                                        event_record["element"] = active_el_info
                                        event_record["selector"] = active_el_info["selector"]
                                        event_record["type"] = "input" if is_printable else "keypress"
                                    session["events"].append(event_record)
                                
                                # Debounce the screenshot and DB save for typing
                                debounce_task = session.get("typing_debounce_task")
                                if debounce_task and not debounce_task.done():
                                    debounce_task.cancel()
                                    
                                async def capture_final_typing(s_id, ev_rec):
                                    try:
                                        await asyncio.sleep(0.5)
                                        sess = sessions.get(s_id)
                                        if not sess:
                                            return
                                        pg = sess.get("page")
                                        if pg and not pg.is_closed():
                                            ev_rec["url"] = pg.url
                                            screenshot = await pg.screenshot(type="jpeg", quality=60)
                                            img_b64 = base64.b64encode(screenshot).decode("utf-8")
                                            ev_rec["screenshot"] = f"data:image/jpeg;base64,{img_b64}"
                                        await save_session(s_id)
                                    except asyncio.CancelledError:
                                        pass
                                    except Exception as err:
                                        logger.error(f"Error in typing debounce capture: {err}")
                                        
                                session["typing_debounce_task"] = asyncio.create_task(capture_final_typing(session_id, event_record))
                                has_executed = False
                    elif event_type == "wheel":
                        delta_x = data.get("deltaX", 0)
                        delta_y = data.get("deltaY", 0)
                        await page.mouse.wheel(delta_x, delta_y)
                        
                        last_event = session["events"][-1] if session["events"] else None
                        should_group = (
                            last_event is not None
                            and last_event.get("type") == "wheel"
                            and (time.time() - last_event.get("ts", 0)) < 2.0
                        )
                        
                        if should_group:
                            last_event["deltaX"] = last_event.get("deltaX", 0) + delta_x
                            last_event["deltaY"] = last_event.get("deltaY", 0) + delta_y
                            last_event["ts"] = time.time()
                            event_record = last_event
                        else:
                            event_record["deltaX"] = delta_x
                            event_record["deltaY"] = delta_y
                            session["events"].append(event_record)
                        
                        # Debounce the screenshot and DB save
                        debounce_task = session.get("scroll_debounce_task")
                        if debounce_task and not debounce_task.done():
                            debounce_task.cancel()
                            
                        async def capture_final_scroll(s_id, ev_rec):
                            try:
                                await asyncio.sleep(0.5)
                                sess = sessions.get(s_id)
                                if not sess:
                                    return
                                pg = sess.get("page")
                                if pg and not pg.is_closed():
                                    ev_rec["url"] = pg.url
                                    screenshot = await pg.screenshot(type="jpeg", quality=60)
                                    img_b64 = base64.b64encode(screenshot).decode("utf-8")
                                    ev_rec["screenshot"] = f"data:image/jpeg;base64,{img_b64}"
                                await save_session(s_id)
                            except asyncio.CancelledError:
                                pass
                            except Exception as err:
                                logger.error(f"Error in scroll debounce capture: {err}")
                                
                        session["scroll_debounce_task"] = asyncio.create_task(capture_final_scroll(session_id, event_record))
                        has_executed = False

                    if has_executed:
                        # Let browser settle briefly
                        await asyncio.sleep(0.15)
                        try:
                            if page and not page.is_closed():
                                event_record["url"] = page.url
                                screenshot = await page.screenshot(type="jpeg", quality=60)
                                img_b64 = base64.b64encode(screenshot).decode("utf-8")
                                event_record["screenshot"] = f"data:image/jpeg;base64,{img_b64}"
                        except Exception as ss_err:
                            logger.error(f"Failed to capture step screenshot/URL: {ss_err}")

                        if not is_grouped_update:
                            session["events"].append(event_record)
                        await save_session(session_id)
                except Exception as e:
                    logger.error(f"Error handling live interaction on {session_id}: {e}")
                    
    except WebSocketDisconnect:
        if websocket in session["active_connections"]:
            session["active_connections"].remove(websocket)
    except Exception as e:
        logger.error(f"WebSocket error on session {session_id}: {e}")
        if websocket in session["active_connections"]:
            session["active_connections"].remove(websocket)
