import asyncio
import uuid
import time
import base64
import logging
from datetime import datetime, timezone
from typing import Dict, List, Any
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, HTTPException, BackgroundTasks
from fastapi.responses import HTMLResponse
from playwright.async_api import async_playwright
from motor.motor_asyncio import AsyncIOMotorClient
from app.core.config import settings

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
            "ts": time.time(),
            "label": label,
            "url": page.url,
            "data": f"data:image/jpeg;base64,{img_b64}"
        }
        await db.automation_sessions.update_one({"session_id": session_id}, {"$push": {"milestones": milestone}})
    except Exception as e:
        logger.error(f"Failed to capture milestone for {session_id}: {e}")

def serialize_session(session: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "sessionId": session["session_id"],
        "status": session["status"],
        "novncUrl": session["novnc_url"],
        "url": session["url"],
        "events": session["events"]
    }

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
        await db.automation_sessions.update_one(
            {"session_id": session_id},
            {
                "$set": {
                    "url": session["url"],
                    "status": session["status"],
                    "novnc_url": session["novnc_url"],
                    "events": session["events"],
                    "storage_state": storage_state,
                    "updated_at": datetime.now(timezone.utc)
                },
                "$setOnInsert": {
                    "session_id": session_id,
                    "created_at": datetime.fromtimestamp(session["created_at"], tz=timezone.utc),
                },
            },
            upsert=True,
        )
    except Exception as e:
        logger.error(f"Failed to save session to DB: {e}")

async def get_session_db(session_id: str):
    if db is not None:
        try:
            return await db.automation_sessions.find_one({"session_id": session_id})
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
        
    # Close playwright page/browser
    page = session.get("page")
    if page and not page.is_closed():
        try:
            await page.close()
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
    
    try:
        pw = await async_playwright().start()
        session["playwright"] = pw
        
        browser = await pw.chromium.launch(headless=True)
        session["browser"] = browser
        
        context = await browser.new_context(viewport={"width": 1280, "height": 800})
        session["context"] = context
        
        page = await context.new_page()
        session["page"] = page
        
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

        # Track every navigation
        page.on("framenavigated", lambda frame: asyncio.create_task(capture_milestone(session_id, page, "navigation")) if frame == page.main_frame else None)
        
        # Navigate to target URL
        await page.goto(url)
    except Exception as e:
        logger.error(f"Failed to start Playwright session {session_id}: {e}")
        session["status"] = "failed"
        await save_session(session_id)
        await cleanup_session_resources(session_id)

async def replay_session_task(session_id: str, events: List[Dict[str, Any]]):
    session = sessions.get(session_id)
    if not session:
        return
    
    try:
        pw = await async_playwright().start()
        session["playwright"] = pw
        
        browser = await pw.chromium.launch(headless=True)
        session["browser"] = browser
        
        context = await browser.new_context(viewport={"width": 1280, "height": 800})
        session["context"] = context
        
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
        
        # Navigate to starting URL
        await page.goto(session["url"])
        await asyncio.sleep(2) # wait for page to stabilize
        
        # Replay events
        last_ts = None
        for event in events:
            if session["status"] != "replaying":
                break
                
            event_type = event.get("type")
            ts = event.get("ts")
            
            # Add realistic delay if timestamp is present
            if last_ts is not None and ts is not None:
                delay = ts - last_ts
                await asyncio.sleep(min(max(delay, 0.2), 3.0))
            else:
                await asyncio.sleep(1.0)
                
            last_ts = ts
            
            try:
                if event_type == "click":
                    x = event.get("x")
                    y = event.get("y")
                    if x is not None and y is not None:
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
            except Exception as e:
                logger.error(f"Error replaying event {event}: {e}")
                
        session["status"] = "done"
        await save_session(session_id)
        
    except Exception as e:
        logger.error(f"Failed to replay session {session_id}: {e}")
        session["status"] = "failed"
        await save_session(session_id)
    finally:
        await cleanup_session_resources(session_id)

@router.post("")
async def create_session(payload: Dict[str, str], background_tasks: BackgroundTasks):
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
        "created_at": time.time(),
        "active_connections": [],
        "playwright": None,
        "browser": None,
        "context": None,
        "page": None,
        "screenshot_task": None
    }
    
    await save_session(session_id)
    background_tasks.add_task(run_session, session_id, url)
    
    return serialize_session(sessions[session_id])

@router.get("")
async def list_sessions():
    all_sessions = []
    if db is not None:
        try:
            # Database is the primary registry
            cursor = db.automation_sessions.find().sort("created_at", -1).limit(50)
            async for doc in cursor:
                session_id = doc["session_id"]
                mem_session = sessions.get(session_id)
                
                all_sessions.append({
                    "sessionId": session_id,
                    "url": mem_session["url"] if mem_session else doc["url"],
                    "status": mem_session["status"] if mem_session else doc["status"],
                    "novncUrl": doc["novnc_url"],
                    "events": mem_session["events"] if mem_session else doc.get("events", []),
                    "createdAt": doc["created_at"].timestamp() if isinstance(doc.get("created_at"), datetime) else doc.get("created_at", 0),
                    "isLive": mem_session is not None
                })
        except Exception as e:
            logger.error(f"Failed to list sessions from DB: {e}")
    return all_sessions

@router.get("/{session_id}")
async def get_session(session_id: str):
    session = sessions.get(session_id)
    if not session:
        db_sess = await get_session_db(session_id)
        if db_sess:
            return {
                "sessionId": db_sess["session_id"],
                "status": db_sess["status"],
                "novncUrl": db_sess["novnc_url"],
                "url": db_sess["url"],
                "events": db_sess["events"]
            }
        raise HTTPException(status_code=404, detail="Session not found")
        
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
        # If session is not in memory, update DB directly
        if db is not None:
            try:
                result = await db.automation_sessions.update_one(
                    {"session_id": session_id},
                    {
                        "$set": {
                            "events": new_events,
                            "updated_at": datetime.now(timezone.utc)
                        }
                    }
                )
                if result.matched_count == 0:
                    raise HTTPException(status_code=404, detail="Session not found")
            except Exception as e:
                logger.error(f"Failed to update session events in DB: {e}")
                raise HTTPException(status_code=500, detail="Internal server error")

    return {"message": "Session updated successfully"}

@router.post("/{session_id}/stop")
async def stop_session(session_id: str):
    session = sessions.get(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
        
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
    
    if session:
        events = session["events"]
        url = session["url"]
        await cleanup_session_resources(session_id)
    else:
        db_sess = await get_session_db(session_id)
        if not db_sess:
            raise HTTPException(status_code=404, detail="Session not found")
        events = db_sess.get("events", [])
        url = db_sess.get("url", "")
        
    novnc_url = f"/api/automation-sessions/{session_id}/viewer"
    sessions[session_id] = {
        "session_id": session_id,
        "url": url,
        "status": "replaying",
        "novnc_url": novnc_url,
        "events": events,
        "created_at": time.time(),
        "active_connections": [],
        "playwright": None,
        "browser": None,
        "context": None,
        "page": None,
        "screenshot_task": None
    }
    
    await save_session(session_id)
    background_tasks.add_task(replay_session_task, session_id, events)
    return {"message": "Replay started"}

@router.get("/{session_id}/viewer", response_class=HTMLResponse)
async def get_viewer(session_id: str):
    session = sessions.get(session_id)
    url = ""
    status = "idle"
    if session:
        url = session["url"]
        status = session["status"]
    else:
        db_sess = await get_session_db(session_id)
        if db_sess:
            url = db_sess["url"]
            status = db_sess["status"]
        else:
            raise HTTPException(status_code=404, detail="Session not found")
            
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
  <div class="screen-container">
    <div id="loadingOverlay" class="loading-overlay">
      <div class="spinner"></div>
      <div id="loadingText">Initializing session...</div>
    </div>
    <canvas id="vncCanvas" width="1280" height="800" tabindex="0"></canvas>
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
    const canvas = document.getElementById("vncCanvas");
    const ctx = canvas.getContext("2d");

    urlBar.textContent = targetUrl;
    
    function updateStateUI(status) {
      stateBadge.textContent = status;
      stateBadge.className = "badge " + (status === "recording" ? "recording" : status === "replaying" ? "replaying" : "");
      statusDot.className = "status-dot " + (status === "recording" ? "" : status === "replaying" ? "replaying" : "disconnected");
    }
    updateStateUI(initialStatus);

    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${protocol}//${window.location.host}/api/automation-sessions/${sessionId}/ws`;
    const ws = new WebSocket(wsUrl);
    ws.binaryType = "blob";

    ws.onopen = () => {
      connBadge.textContent = "Connected";
      connBadge.className = "badge conn";
      loadingText.textContent = "Waiting for screen stream...";
    };

    ws.onclose = () => {
      connBadge.textContent = "Disconnected";
      connBadge.className = "badge conn dis";
      statusDot.classList.add("disconnected");
      loadingOverlay.classList.remove("hidden");
      loadingText.textContent = "Session closed";
    };

    ws.onerror = (err) => {
      console.error("WebSocket error:", err);
      loadingText.textContent = "Connection error";
    };

    ws.onmessage = async (event) => {
      if (event.data instanceof Blob) {
        loadingOverlay.classList.add("hidden");
        
        const blob = event.data;
        const url = URL.createObjectURL(blob);
        const img = new Image();
        img.onload = () => {
          ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
          URL.revokeObjectURL(url);
        };
        img.src = url;
      } else {
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "status") {
            updateStateUI(msg.status);
          }
        } catch(e) {
          console.error(e);
        }
      }
    };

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
    
    return HTMLResponse(content=html_content)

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
                "created_at": db_sess.get("created_at", time.time()),
                "active_connections": [],
                "playwright": None,
                "browser": None,
                "context": None,
                "page": None,
                "screenshot_task": None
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
                                                    type: target.type || ''
                                                };
                                            }
                                            target = target.parentElement;
                                        }
                                        return {
                                            tagName: el.tagName.toUpperCase(),
                                            text: (el.innerText || el.textContent || '').trim().substring(0, 100),
                                            id: el.id || '',
                                            className: el.className || '',
                                            type: el.type || ''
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
                                # If it's a submit button, capture milestone
                                if element_info.get("type") == "submit":
                                    asyncio.create_task(capture_milestone(session_id, page, "submit_click"))
                            session["events"].append(event_record)
                            await save_session(session_id)
                            
                    elif event_type == "keypress":
                        key = data.get("key")
                        if key:
                            await page.keyboard.press(key)
                            event_record["key"] = key
                            session["events"].append(event_record)
                            await save_session(session_id)
                    elif event_type == "wheel":
                        delta_x = data.get("deltaX", 0)
                        delta_y = data.get("deltaY", 0)
                        await page.mouse.wheel(delta_x, delta_y)
                        event_record["deltaX"] = delta_x
                        event_record["deltaY"] = delta_y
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
