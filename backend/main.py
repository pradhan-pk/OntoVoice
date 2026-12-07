import array
import asyncio
import contextlib
import importlib.metadata
import json
import logging
import sys
import time
import uuid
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

# Dedicated unbuffered logger that always shows in Uvicorn's console
logger = logging.getLogger("ontovoice")
logger.setLevel(logging.INFO)
if not logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%H:%M:%S"))
    logger.addHandler(_handler)
logger.propagate = False

app = FastAPI(title="OntoVoice Prototype")

STATIC_DIR = BASE_DIR / "static"
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.on_event("startup")
async def _log_startup_info() -> None:
    adk_v = importlib.metadata.version("google-adk")
    genai_v = importlib.metadata.version("google-genai")
    logger.info("OntoVoice booted from %s", __file__)
    logger.info("Model=%s | google-adk=%s | google-genai=%s", LIVE_MODEL, adk_v, genai_v)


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
    verdict = await armor_guard.sanitize_text(payload.get("text", ""))
    await ui_hub.broadcast("model_armor_verdict", {"draft_id": "LIVE-PROBE", **verdict})
    return verdict


def _pcm_peak(pcm_bytes: bytes) -> int:
    if len(pcm_bytes) < 2:
        return 0
    samples = array.array("h")
    samples.frombytes(pcm_bytes[: len(pcm_bytes) - (len(pcm_bytes) % 2)])
    return max((abs(s) for s in samples), default=0)


@app.websocket("/ws/live")
async def websocket_live(websocket: WebSocket) -> None:
    await websocket.accept()
    user_id = f"banker-{uuid.uuid4().hex[:6]}"
    session_id = f"sess-{uuid.uuid4().hex[:8]}"

    await session_service.create_session(app_name=APP_NAME, user_id=user_id, session_id=session_id)
    live_request_queue = LiveRequestQueue()
    run_config = build_live_run_config()
    hub_queue = ui_hub.subscribe()

    logger.info("[WS OPEN] session=%s model=%s", session_id, LIVE_MODEL)
    turn_state: Dict[str, Any] = {
        "last_user_activity_ts": None,
        "first_audio_sent": False,
        "mic_chunks": 0,
        "audio_out_chunks": 0,
    }

    async def send_json(msg: Dict[str, Any]) -> None:
        await websocket.send_text(json.dumps(msg))

    await send_json({"type": "session_ready", "payload": {"session_id": session_id, "model": LIVE_MODEL}})

    async def upstream_loop() -> None:
        try:
            while True:
                msg = await websocket.receive()
                if msg.get("type") == "websocket.disconnect":
                    logger.info("[WS DISCONNECT] session=%s", session_id)
                    break

                if msg.get("bytes"):
                    raw = msg["bytes"]
                    turn_state["mic_chunks"] += 1
                    if turn_state["mic_chunks"] == 1 or turn_state["mic_chunks"] % 25 == 0:
                        logger.info(
                            "[MIC IN] chunks=%d bytes=%d peak=%d",
                            turn_state["mic_chunks"],
                            len(raw),
                            _pcm_peak(raw),
                        )
                    live_request_queue.send_realtime(
                        types.Blob(data=raw, mime_type="audio/pcm;rate=16000")
                    )
                elif msg.get("text"):
                    data = json.loads(msg["text"])
                    kind = data.get("type")
                    logger.info("[WS TEXT IN] type=%s data=%s", kind, str(data)[:160])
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
            logger.info("[WS DISCONNECT EXC] session=%s", session_id)

    async def downstream_loop() -> None:
        logger.info("[ADK] Starting runner.run_live() for session=%s", session_id)
        async with contextlib.aclosing(
            runner.run_live(
                user_id=user_id,
                session_id=session_id,
                live_request_queue=live_request_queue,
                run_config=run_config,
            )
        ) as live_events:
            async for event in live_events:
                err_code = getattr(event, "error_code", None)
                err_msg = getattr(event, "error_message", None)
                if err_code or err_msg:
                    logger.error("[GEMINI ERROR EVENT] code=%s msg=%s", err_code, err_msg)
                    await send_json({"type": "error", "payload": {"message": f"{err_code}: {err_msg}"}})
                    continue

                if getattr(event, "interrupted", False):
                    logger.info("[GEMINI] Barge-in interrupted")
                    turn_state["first_audio_sent"] = False
                    await send_json({"type": "interrupted", "payload": {"ts": time.time()}})

                in_tr = getattr(event, "input_transcription", None)
                if in_tr and getattr(in_tr, "text", None):
                    logger.info("[USER TR] %s (finished=%s)", in_tr.text, getattr(in_tr, "finished", False))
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
                    logger.info("[AGENT TR] %s", out_tr.text)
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

                for fc in event.get_function_calls():
                    logger.info("[TOOL CALL] %s(%s)", fc.name, dict(fc.args or {}))
                    await send_json({"type": "tool_call", "payload": {"name": fc.name, "args": dict(fc.args or {})}})

                for fr in event.get_function_responses():
                    logger.info("[TOOL RESP] %s -> %s", fr.name, str(fr.response)[:160])

                if event.content and event.content.parts:
                    for part in event.content.parts:
                        inline = getattr(part, "inline_data", None)
                        if inline and inline.data and (inline.mime_type or "").startswith("audio/pcm"):
                            turn_state["audio_out_chunks"] += 1
                            if not turn_state["first_audio_sent"]:
                                ttfb_ms = (
                                    round((time.perf_counter() - turn_state["last_user_activity_ts"]) * 1000)
                                    if turn_state["last_user_activity_ts"]
                                    else 0
                                )
                                turn_state["first_audio_sent"] = True
                                logger.info("[AUDIO OUT] First chunk bytes=%d TTFB=%dms", len(inline.data), ttfb_ms)
                                if ttfb_ms > 0:
                                    await send_json({"type": "ttfb", "payload": {"ms": ttfb_ms}})
                            elif turn_state["audio_out_chunks"] % 25 == 0:
                                logger.info("[AUDIO OUT] chunks=%d", turn_state["audio_out_chunks"])
                            await websocket.send_bytes(inline.data)

                if getattr(event, "turn_complete", False):
                    logger.info("[GEMINI] Turn complete (audio_out_chunks=%d)", turn_state["audio_out_chunks"])
                    turn_state["first_audio_sent"] = False
                    await send_json({"type": "turn_complete", "payload": {}})

    async def hub_forward_loop() -> None:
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
        live_request_queue.close()
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            if not task.cancelled() and task.exception():
                err = task.exception()
                logger.exception("[TASK CRASH] %s failed", task.get_name(), exc_info=err)
                try:
                    await send_json({"type": "error", "payload": {"message": str(err)}})
                except Exception:
                    pass
    finally:
        live_request_queue.close()
        ui_hub.unsubscribe(hub_queue)
        logger.info("[WS CLOSED] session=%s", session_id)