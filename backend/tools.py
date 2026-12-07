import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from backend.config import EVENT_LOG_PATH, ONTOLOGY_SCHEMA_PATH, SQLITE_DB_PATH
from backend.event_bus import LocalKafkaBus
from backend.hybrid_search import LocalHybridSearch
from backend.model_armor import armor_guard
from backend.ontology_engine import OntologyEdge, OntologyEngine, OntologyNode
from backend.realtime_hub import ui_hub
from backend.seed_data import RESEARCH_DOCUMENTS, seed_ontology

# Singletons shared across ADK tools and FastAPI endpoints
ontology_engine = OntologyEngine(ONTOLOGY_SCHEMA_PATH, SQLITE_DB_PATH)
seed_ontology(ontology_engine)
search_engine = LocalHybridSearch(RESEARCH_DOCUMENTS)
event_bus = LocalKafkaBus(EVENT_LOG_PATH)

# In-memory two-phase commit staging store: draft_id -> draft payload
PENDING_DRAFTS: Dict[str, Dict[str, Any]] = {}


async def _on_ticket_event(envelope: Dict[str, Any]) -> None:
    """Kafka consumer: materializes DealTicket event into live Ontology Graph + pushes UI delta."""
    val = envelope["value"]
    node = OntologyNode(
        id=val["node_id"],
        entity_type="DealTicket",
        label=f"Ticket #{val['ticket_code']} (${val['notional_usd_m']}M)",
        properties={
            "ticket_code": val["ticket_code"],
            "currency_pair": val["currency_pair"],
            "tenor": val["tenor"],
            "notional_usd_m": val["notional_usd_m"],
            "priority": val["priority"],
            "status": "CONFIRMED_DESK_QUEUED",
            "notes": val.get("notes", ""),
            "kafka_offset": envelope["offset"],
        },
    )
    edge = OntologyEdge(
        source=val["client_id"],
        target=val["node_id"],
        relation="LINKED_TICKET",
        metadata={"event_id": envelope["event_id"], "kafka_offset": envelope["offset"]},
    )
    created_node = await ontology_engine.upsert_node(node)
    created_edge = await ontology_engine.upsert_edge(edge)
    await ui_hub.broadcast("graph_delta", {"node": created_node, "edge": created_edge, "event": envelope})


async def _on_insight_event(envelope: Dict[str, Any]) -> None:
    """Kafka consumer: materializes post-meeting TribalInsight into live Ontology Graph."""
    val = envelope["value"]
    node = OntologyNode(
        id=val["node_id"],
        entity_type="TribalInsight",
        label=f"Insight: {val['summary'][:28]}...",
        properties={
            "summary": val["summary"],
            "competitor": val.get("competitor", "Unspecified"),
            "captured_by": "Voice Field Debrief",
            "confidence": "VERBAL_CONFIRMED",
            "created_at": envelope["timestamp"],
            "kafka_offset": envelope["offset"],
        },
    )
    edge = OntologyEdge(
        source=val["client_id"],
        target=val["node_id"],
        relation="CAPTURED_INSIGHT",
        metadata={"event_id": envelope["event_id"], "kafka_offset": envelope["offset"]},
    )
    created_node = await ontology_engine.upsert_node(node)
    created_edge = await ontology_engine.upsert_edge(edge)
    await ui_hub.broadcast("graph_delta", {"node": created_node, "edge": created_edge, "event": envelope})


event_bus.subscribe("desk.tickets", _on_ticket_event)
event_bus.subscribe("ontology.insights", _on_insight_event)


# ===================== READ-ONLY ONTOLOGY & SEARCH TOOLS =====================

async def resolve_entity(query: str) -> Dict[str, Any]:
    """Find matching enterprise entities (Clients, Mandates, Exposures, Tickets) by name or keyword."""
    t0 = time.perf_counter()
    matches = ontology_engine.resolve_entity(query)
    rtt_ms = round((time.perf_counter() - t0) * 1000, 1)
    await ui_hub.broadcast("tool_telemetry", {"tool": "resolve_entity", "rtt_ms": rtt_ms, "query": query})
    return {"matches": matches, "count": len(matches), "rtt_ms": rtt_ms}


async def traverse_ontology_graph(entity_id: str, hops: int = 2) -> Dict[str, Any]:
    """Traverse multi-hop relationships from an entity ID (e.g. client_tata_motors) across CRM, Exposures, Tickets, and Research."""
    t0 = time.perf_counter()
    subgraph = ontology_engine.traverse(entity_id, hops=hops)
    rtt_ms = round((time.perf_counter() - t0) * 1000, 1)
    await ui_hub.broadcast(
        "tool_telemetry",
        {"tool": "traverse_ontology_graph", "rtt_ms": rtt_ms, "active_nodes": [n["id"] for n in subgraph.get("nodes", [])]},
    )
    return {"subgraph": subgraph, "rtt_ms": rtt_ms}


async def hybrid_search_research(query: str, top_k: int = 3) -> Dict[str, Any]:
    """Search English IB FX & Rates research reports using hybrid BM25 + semantic retrieval and return cited snippets."""
    t0 = time.perf_counter()
    hits = search_engine.search(query, top_k=top_k)
    rtt_ms = round((time.perf_counter() - t0) * 1000, 1)
    await ui_hub.broadcast("citations", {"query": query, "hits": hits, "rtt_ms": rtt_ms})
    await ui_hub.broadcast("tool_telemetry", {"tool": "hybrid_search_research", "rtt_ms": rtt_ms})
    return {"results": hits, "rtt_ms": rtt_ms}


# ===================== GOVERNED TWO-PHASE WRITE TOOLS =====================

async def draft_structuring_ticket(
    client_id: str,
    currency_pair: str,
    tenor: str,
    notional_usd_m: float,
    priority: str = "HIGH",
    notes: str = "",
) -> Dict[str, Any]:
    """Stage a Deal Desk FX structuring ticket for mandatory spoken read-back confirmation BEFORE committing."""
    matches = ontology_engine.resolve_entity(client_id)
    if not matches:
        return {"status": "ERROR", "message": f"Client '{client_id}' not found in ontology."}
    resolved_client = matches[0]

    draft_id = f"DFT-{uuid.uuid4().hex[:5].upper()}"
    ticket_code = f"FX-{9043 + len(ontology_engine.graph.nodes)}"
    draft = {
        "draft_id": draft_id,
        "action_type": "CREATE_STRUCTURING_TICKET",
        "topic": "desk.tickets",
        "status": "AWAITING_VERBAL_CONFIRMATION",
        "client_id": resolved_client["id"],
        "client_name": resolved_client["label"],
        "payload": {
            "node_id": f"ticket_{ticket_code.lower().replace('-', '_')}",
            "ticket_code": ticket_code,
            "client_id": resolved_client["id"],
            "currency_pair": currency_pair.upper(),
            "tenor": tenor.upper(),
            "notional_usd_m": float(notional_usd_m),
            "priority": priority.upper(),
            "notes": notes,
        },
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    PENDING_DRAFTS[draft_id] = draft
    await ui_hub.broadcast("draft_pending", draft)
    return {
        "status": "DRAFT_VALIDATED",
        "draft_id": draft_id,
        "read_back_required": True,
        "parameters_to_read_back": {
            "client": resolved_client["label"],
            "ticket_code": ticket_code,
            "currency_pair": currency_pair.upper(),
            "tenor": tenor.upper(),
            "notional_usd_m": notional_usd_m,
            "priority": priority.upper(),
        },
        "instruction": "Read back ALL parameters clearly and wait for explicit verbal confirmation before calling commit_pending_action.",
    }


async def draft_tribal_insight(
    client_id: str,
    summary: str,
    competitor: str = "Unspecified",
) -> Dict[str, Any]:
    """Stage a post-meeting tribal knowledge insight to be written back to the live Knowledge Graph after verbal confirmation."""
    matches = ontology_engine.resolve_entity(client_id)
    if not matches:
        return {"status": "ERROR", "message": f"Client '{client_id}' not found in ontology."}
    resolved_client = matches[0]

    draft_id = f"INS-{uuid.uuid4().hex[:5].upper()}"
    draft = {
        "draft_id": draft_id,
        "action_type": "PUBLISH_TRIBAL_INSIGHT",
        "topic": "ontology.insights",
        "status": "AWAITING_VERBAL_CONFIRMATION",
        "client_id": resolved_client["id"],
        "client_name": resolved_client["label"],
        "payload": {
            "node_id": f"insight_{uuid.uuid4().hex[:6]}",
            "client_id": resolved_client["id"],
            "summary": summary,
            "competitor": competitor,
        },
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    PENDING_DRAFTS[draft_id] = draft
    await ui_hub.broadcast("draft_pending", draft)
    return {
        "status": "DRAFT_VALIDATED",
        "draft_id": draft_id,
        "read_back_required": True,
        "parameters_to_read_back": {"client": resolved_client["label"], "summary": summary, "competitor": competitor},
        "instruction": "Read back the insight summary and ask the banker to confirm before calling commit_pending_action.",
    }


async def commit_pending_action(draft_id: str, verbal_confirmation: str = "Confirmed verbally") -> Dict[str, Any]:
    """Run GCP Model Armor DLP/injection screening on a staged draft, then publish to Kafka event bus to update the live graph."""
    draft = PENDING_DRAFTS.get(draft_id)
    if not draft:
        return {"status": "ERROR", "message": f"No pending draft found for draft_id '{draft_id}'."}

    # 1. Screen payload + verbal confirmation via Google Cloud Model Armor (Text)
    audit_text = f"Action: {draft['action_type']} | Client: {draft['client_name']} | Payload: {draft['payload']} | Confirmation: {verbal_confirmation}"
    verdict = await armor_guard.sanitize_text(audit_text)
    await ui_hub.broadcast("model_armor_verdict", {"draft_id": draft_id, **verdict})

    if not verdict["allowed"]:
        draft["status"] = "BLOCKED_BY_MODEL_ARMOR"
        await ui_hub.broadcast("draft_resolved", {"draft_id": draft_id, "status": "BLOCKED_BY_MODEL_ARMOR", "verdict": verdict})
        return {
            "status": "BLOCKED_BY_MODEL_ARMOR",
            "reason": f"Model Armor detected policy violation: {verdict['triggered_filters']}",
            "engine": verdict["engine"],
        }

    # 2. Publish durable event to Kafka-compatible EventBus -> updates NetworkX + SQLite + UI Graph live
    envelope = await event_bus.publish(
        topic=draft["topic"],
        key=draft["client_id"],
        value=draft["payload"],
    )
    PENDING_DRAFTS.pop(draft_id, None)
    await ui_hub.broadcast(
        "draft_resolved",
        {"draft_id": draft_id, "status": "COMMITTED", "event_id": envelope["event_id"], "offset": envelope["offset"]},
    )
    return {
        "status": "COMMITTED",
        "draft_id": draft_id,
        "event_id": envelope["event_id"],
        "kafka_offset": envelope["offset"],
        "model_armor": verdict["match_state"],
        "message": "Action verified by Model Armor and written back to the live Enterprise Ontology Graph.",
    }


async def cancel_pending_action(draft_id: str) -> Dict[str, Any]:
    """Cancel a pending staged draft if the banker declines confirmation."""
    removed = PENDING_DRAFTS.pop(draft_id, None)
    await ui_hub.broadcast("draft_resolved", {"draft_id": draft_id, "status": "CANCELLED"})
    if not removed:
        return {"status": "NOT_FOUND", "draft_id": draft_id}
    return {"status": "CANCELLED", "draft_id": draft_id}