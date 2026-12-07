import asyncio
import json
import time
import uuid
from pathlib import Path
from typing import Any, Dict

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from google.adk.agents import LiveRequestQueue
from google.genai import types

from backend.agent import APP_NAME, build_live_run_config, runner, session_service
from backend.config import BASE_DIR, ENABLE_MODEL_ARMOR, LIVE_MODEL, MODEL_ARMOR_TEMPLATE
from backend.model_armor import armor_guard
from backend.realtime_hub import ui_hub
from backend.seed_data import seed_ontology
from backend.tools import (
    PENDING_DRAFTS,
    cancel_pending_action,
    commit_pending_action,
    event_bus,
    ontology_engine,
)

app = FastAPI(title="OntoVoice Prototype")

STATIC_DIR = BASE_DIR / "static"
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/state")
async def get_state() -> Dict[str, Any]:
    return {
        "model": LIVE_MODEL,
        "model_armor_enabled": ENABLE_MODEL_ARMOR,
        "model_armor_template": MODEL_ARMOR_TEMPLATE.split("/")[-1],
        "graph": ontology_engine.export_full_graph(),
        "events": event_bus.recent_events(limit=25),
        "pending_drafts": list(PENDING_DRAFTS.values()),
    }


@app.post("/api/reset")
async def reset_demo() -> Dict[str, Any]:
    PENDING_DRAFTS.clear()
    seed_ontology(ontology_engine, force=True)
    graph = ontology_engine.export_full_graph()
    await ui_hub.broadcast("graph_reset", graph)
    return {"status": "ok", "graph": graph}


@app.post("/api/test-armor")
async def test_armor(payload: Dict[str, str]) -> Dict[str, Any]:
    """Quick endpoint to live-test GCP Model Armor DLP/Prompt-Injection screening."""
    verdict = await armor_guard.sanitize_text(payload.get("text", ""))
    await ui_hub.broadcast("model_armor_verdict", {"draft_id": "LIVE-PROBE", **verdict})
    return verdict


@app.websocket("/ws/live")
async def websocket_live(websocket: WebSocket) -> None:
    await websocket.accept()
    user_id = f"banker-{uuid.uuid4().hex[:6]}"
    session_id = f"sess-{uuid.uuid4().hex[:8]}"

    session = await session_service.create_session(
        app_name=APP_NAME, user_id=user_id, session_id=session_id
    )
    live_request_queue = LiveRequestQueue()
    run_config = build_live_run_config()
    hub_queue = ui_hub.subscribe()

    # Track server-side turn latency
    turn_state = {"last_user_activity_ts": None, "first_audio_sent": False}

    async def send_json(msg: Dict[str, Any]) -> None:
        await websocket.send_text(json.dumps(msg))

    await send_json(
        {
            "type": "session_ready",
            "payload": {"session_id": session_id, "model": LIVE_MODEL},
        }
    )

    async def upstream_loop() -> None:
        """Receives binary 16kHz PCM audio or JSON control commands from browser."""
        try:
            while True:
                msg = await websocket.receive()
                if msg.get("type") == "websocket.disconnect":
                    break

                if msg.get("bytes"):
                    turn_state["last_user_activity_ts"] = time.perf_counter()
                    live_request_queue.send_realtime(
                        types.Blob(data=msg["bytes"], mime_type="audio/pcm;rate=16000")
                    )
                elif msg.get("text"):
                    data = json.loads(msg["text"])
                    kind = data.get("type")
                    if kind == "text_input" and data.get("text"):
                        turn_state["last_user_activity_ts"] = time.perf_counter()
                        turn_state["first_audio_sent"] = False
                        live_request_queue.send_content(
                            types.Content(role="user", parts=[types.Part.from_text(text=data["text"])])
                        )
                    elif kind == "ui_confirm_draft" and data.get("draft_id"):
                        res = await commit_pending_action(data["draft_id"], "Confirmed via UI button")
                        await send_json({"type": "system_notice", "payload": res})
                    elif kind == "ui_cancel_draft" and data.get("draft_id"):
                        res = await cancel_pending_action(data["draft_id"])
                        await send_json({"type": "system_notice", "payload": res})
        except WebSocketDisconnect:
            pass

    async def downstream_loop() -> None:
        """Streams Gemini Live 24kHz PCM audio, transcripts, interruptions, and tool events to browser."""
        async for event in runner.run_live(
            session=session,
            live_request_queue=live_request_queue,
            run_config=run_config,
        ):
            # 1. Instant barge-in interruption signal
            if getattr(event, "interrupted", False):
                turn_state["first_audio_sent"] = False
                await send_json({"type": "interrupted", "payload": {"ts": time.time()}})

            # 2. Live Hinglish/English input & output transcriptions
            in_tr = getattr(event, "input_transcription", None)
            if in_tr and getattr(in_tr, "text", None):
                turn_state["last_user_activity_ts"] = time.perf_counter()
                turn_state["first_audio_sent"] = False
                await send_json(
                    {
                        "type": "transcript",
                        "payload": {
                            "role": "user",
                            "text": in_tr.text,
                            "finished": bool(getattr(in_tr, "finished", False)),
                        },
                    }
                )

            out_tr = getattr(event, "output_transcription", None)
            if out_tr and getattr(out_tr, "text", None):
                await send_json(
                    {
                        "type": "transcript",
                        "payload": {
                            "role": "agent",
                            "text": out_tr.text,
                            "finished": bool(getattr(out_tr, "finished", False)),
                        },
                    }
                )

            # 3. Audio PCM bytes + tool call status
            if event.content and event.content.parts:
                for part in event.content.parts:
                    inline = getattr(part, "inline_data", None)
                    if inline and inline.data and (inline.mime_type or "").startswith("audio/pcm"):
                        if not turn_state["first_audio_sent"] and turn_state["last_user_activity_ts"]:
                            ttfb_ms = round((time.perf_counter() - turn_state["last_user_activity_ts"]) * 1000)
                            turn_state["first_audio_sent"] = True
                            await send_json({"type": "ttfb", "payload": {"ms": ttfb_ms}})
                        await websocket.send_bytes(inline.data)
                    elif getattr(part, "function_call", None):
                        fc = part.function_call
                        await send_json(
                            {"type": "tool_call", "payload": {"name": fc.name, "args": dict(fc.args or {})}}
                        )

            if getattr(event, "turn_complete", False):
                turn_state["first_audio_sent"] = False
                await send_json({"type": "turn_complete", "payload": {}})

    async def hub_forward_loop() -> None:
        """Forwards Ontology Graph diffs, Model Armor verdicts, and Kafka events to this browser."""
        while True:
            msg = await hub_queue.get()
            await send_json(msg)

    tasks = [
        asyncio.create_task(upstream_loop(), name="upstream"),
        asyncio.create_task(downstream_loop(), name="downstream"),
        asyncio.create_task(hub_forward_loop(), name="hub_forward"),
    ]
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        for task in done:
            if not task.cancelled() and task.exception():
                await send_json({"type": "error", "payload": {"message": str(task.exception())}})
    except Exception:
        pass
    finally:
        live_request_queue.close()
        ui_hub.unsubscribe(hub_queue)