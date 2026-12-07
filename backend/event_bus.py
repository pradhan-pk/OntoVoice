import asyncio
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List


EventHandler = Callable[[Dict[str, Any]], Awaitable[None]]


class LocalKafkaBus:
    """Kafka-envelope async pub/sub event bus backed by an append-only JSONL commit log."""

    def __init__(self, log_path: Path) -> None:
        self.log_path = log_path
        self._subscribers: Dict[str, List[EventHandler]] = {}
        self._offset = self._count_existing_events()

    def _count_existing_events(self) -> int:
        if not self.log_path.exists():
            return 0
        with open(self.log_path, "r", encoding="utf-8") as f:
            return sum(1 for _ in f)

    def subscribe(self, topic: str, handler: EventHandler) -> None:
        self._subscribers.setdefault(topic, []).append(handler)

    async def publish(self, topic: str, key: str, value: Dict[str, Any]) -> Dict[str, Any]:
        self._offset += 1
        envelope = {
            "event_id": f"evt-{uuid.uuid4().hex[:8]}",
            "topic": topic,
            "partition": 0,
            "offset": self._offset,
            "key": key,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "value": value,
        }
        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(envelope) + "\n")

        for handler in self._subscribers.get(topic, []):
            await handler(envelope)
        for handler in self._subscribers.get("*", []):
            await handler(envelope)
        return envelope

    def recent_events(self, limit: int = 20) -> List[Dict[str, Any]]:
        if not self.log_path.exists():
            return []
        with open(self.log_path, "r", encoding="utf-8") as f:
            lines = f.readlines()[-limit:]
        return [json.loads(line) for line in reversed(lines) if line.strip()]