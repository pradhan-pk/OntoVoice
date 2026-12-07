import asyncio
from typing import Any, Dict, Set


class RealtimeHub:
    """Fans out live graph diffs, Model Armor verdicts, citations, and Kafka events to UI clients."""

    def __init__(self) -> None:
        self._queues: Set[asyncio.Queue] = set()

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        self._queues.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._queues.discard(q)

    async def broadcast(self, event_type: str, payload: Dict[str, Any]) -> None:
        msg = {"type": event_type, "payload": payload}
        for q in list(self._queues):
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                pass


ui_hub = RealtimeHub()