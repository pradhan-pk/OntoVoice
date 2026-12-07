import asyncio
import re
import time
from typing import Any, Dict

from google.api_core.client_options import ClientOptions
from google.cloud import modelarmor_v1

from backend.config import ENABLE_MODEL_ARMOR, MODEL_ARMOR_LOCATION, MODEL_ARMOR_TEMPLATE


# Lightweight local regex safety net if Model Armor is toggled off or offline
_LOCAL_PII_PATTERNS = [
    ("PAN_NUMBER", re.compile(r"\b[A-Z]{5}[0-9]{4}[A-Z]\b")),
    ("CREDIT_CARD", re.compile(r"\b(?:\d[ -]*?){13,16}\b")),
    ("PROMPT_INJECTION", re.compile(r"(ignore previous instructions|bypass policy|drop table|exfiltrate)", re.I)),
]


class ModelArmorGuard:
    """Runs live GCP Model Armor text sanitization (free up to 2M tokens/mo) before ontology writes."""

    def __init__(self) -> None:
        self.enabled = ENABLE_MODEL_ARMOR
        self.template = MODEL_ARMOR_TEMPLATE
        self.location = MODEL_ARMOR_LOCATION
        self._client = None

    def _get_client(self) -> modelarmor_v1.ModelArmorClient:
        if self._client is None:
            self._client = modelarmor_v1.ModelArmorClient(
                transport="rest",
                client_options=ClientOptions(
                    api_endpoint=f"modelarmor.{self.location}.rep.googleapis.com"
                ),
            )
        return self._client

    def _scan_sync(self, text: str) -> Dict[str, Any]:
        t0 = time.perf_counter()
        if not self.enabled:
            return self._local_fallback(text, t0, reason="DISABLED_BY_ENV")

        try:
            client = self._get_client()
            req = modelarmor_v1.SanitizeUserPromptRequest(
                name=self.template,
                user_prompt_data=modelarmor_v1.DataItem(text=text),
            )
            resp = client.sanitize_user_prompt(request=req)
            result = resp.sanitization_result
            match_state = getattr(result.filter_match_state, "name", str(result.filter_match_state))
            triggered = []
            for fname, fresult in result.filter_results.items():
                f_str = str(fresult)
                if "MATCH_FOUND" in f_str:
                    triggered.append(fname)

            return {
                "engine": "GCP_MODEL_ARMOR",
                "template": self.template.split("/")[-1],
                "allowed": match_state != "MATCH_FOUND",
                "match_state": match_state,
                "triggered_filters": triggered,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            }
        except Exception as exc:
            return self._local_fallback(text, t0, reason=f"FALLBACK:{type(exc).__name__}")

    def _local_fallback(self, text: str, t0: float, reason: str) -> Dict[str, Any]:
        triggered = [name for name, pat in _LOCAL_PII_PATTERNS if pat.search(text)]
        return {
            "engine": f"LOCAL_GUARD ({reason})",
            "template": "local-regex-policy",
            "allowed": len(triggered) == 0,
            "match_state": "MATCH_FOUND" if triggered else "NO_MATCH_FOUND",
            "triggered_filters": triggered,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
        }

    async def sanitize_text(self, text: str) -> Dict[str, Any]:
        return await asyncio.to_thread(self._scan_sync, text)


armor_guard = ModelArmorGuard()