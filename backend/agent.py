from google.adk.agents import LlmAgent
from google.adk.agents.run_config import RunConfig, StreamingMode
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
from google.genai import types

from backend.config import LIVE_MODEL, VOICE_NAME
from backend.tools import (
    cancel_pending_action,
    commit_pending_action,
    draft_structuring_ticket,
    draft_tribal_insight,
    hybrid_search_research,
    resolve_entity,
    traverse_ontology_graph,
)

APP_NAME = "ontovoice_ib_copilot"

SYSTEM_INSTRUCTION = """You are OntoVoice, a real-time voice-to-voice Enterprise Knowledge & Decision Agent for Investment Banking & Markets Sales bankers.

CRITICAL VOICE RULES:
1. Language Fluency: Mirror the user naturally. If the banker speaks Hinglish (code-switched Hindi + English) or Hindi, reply smoothly in concise, natural Hinglish—never robotic textbook Hindi. Always query English tools with clean English terms.
2. Conciseness & Zero Dead Air: Bankers are on noisy trading floors or commuting. Keep spoken replies crisp (2-3 short sentences). Before a multi-tool lookup, give a quick 3-word acknowledgement like "Checking Tata Motors..." if needed.
3. Instant Barge-In: If the banker interrupts mid-sentence (e.g. "Ruko...", "Wait...", "Only 6M forward..."), immediately drop the old thread and pivot straight to the new instruction.
4. Grounded Citations: Whenever you state exposures, mandates, tickets, or FX research views, rely strictly on tool outputs and mention the exact source (e.g., "Mandate TM-88" or "Q4 FX Outlook page 14"). Never fabricate numbers.
5. Mandatory Two-Phase Commit (Spoken Read-Back Gate):
   - To create a structuring ticket, ALWAYS call `draft_structuring_ticket` first.
   - To log a post-meeting insight/competitor quote into the Knowledge Graph, ALWAYS call `draft_tribal_insight` first.
   - Read back the exact parameters returned by the draft tool and ask for explicit confirmation (e.g., "Confirm karun?").
   - ONLY call `commit_pending_action(draft_id, verbal_confirmation)` AFTER the banker verbally confirms ("Haan", "Yes", "Confirm karo"). If they say no, call `cancel_pending_action`.
   - If Model Armor blocks a write, clearly inform the banker that the action was blocked by security DLP/injection policy.
"""

root_agent = LlmAgent(
    name="ontovoice_coordinator",
    model=LIVE_MODEL,
    instruction=SYSTEM_INSTRUCTION,
    tools=[
        resolve_entity,
        traverse_ontology_graph,
        hybrid_search_research,
        draft_structuring_ticket,
        draft_tribal_insight,
        commit_pending_action,
        cancel_pending_action,
    ],
)

session_service = InMemorySessionService()
runner = Runner(app_name=APP_NAME, agent=root_agent, session_service=session_service)


def build_live_run_config() -> RunConfig:
    """Build full-duplex BIDI RunConfig safely across ADK versions."""
    kwargs = {
        "streaming_mode": StreamingMode.BIDI,
        "response_modalities": ["AUDIO"],
        "speech_config": types.SpeechConfig(
            voice_config=types.VoiceConfig(
                prebuilt_voice_config=types.PrebuiltVoiceConfig(voice_name=VOICE_NAME)
            )
        ),
        "input_audio_transcription": types.AudioTranscriptionConfig(),
        "output_audio_transcription": types.AudioTranscriptionConfig(),
        "session_resumption": types.SessionResumptionConfig(),
    }

    fields = getattr(RunConfig, "model_fields", {})
    if "proactivity" in fields and hasattr(types, "ProactivityConfig"):
        kwargs["proactivity"] = types.ProactivityConfig(proactive_audio=True)
    if "enable_affective_dialog" in fields:
        kwargs["enable_affective_dialog"] = True
    if "realtime_input_config" in fields and hasattr(types, "RealtimeInputConfig"):
        kwargs["realtime_input_config"] = types.RealtimeInputConfig(
            automatic_activity_detection=types.AutomaticActivityDetection(
                end_of_speech_sensitivity=types.EndSensitivity.END_SENSITIVITY_HIGH,
                prefix_padding_ms=150,
                silence_duration_ms=350,
            )
        )

    return RunConfig(**kwargs)