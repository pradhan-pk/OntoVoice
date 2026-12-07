import asyncio
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import networkx as nx
import yaml
from pydantic import BaseModel, Field, ValidationError


class OntologyNode(BaseModel):
    id: str
    entity_type: str
    label: str
    properties: Dict[str, Any] = Field(default_factory=dict)
    updated_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class OntologyEdge(BaseModel):
    source: str
    target: str
    relation: str
    metadata: Dict[str, Any] = Field(default_factory=dict)


class OntologyEngine:
    """YAML-schema-validated operational ontology backed by NetworkX + SQLite write-through."""

    def __init__(self, schema_path: Path, db_path: Path) -> None:
        self.schema_path = schema_path
        self.db_path = db_path
        self.schema = self._load_schema()
        self.graph = nx.MultiDiGraph()
        self._lock = asyncio.Lock()
        self._init_db()
        self._load_from_db()

    def _load_schema(self) -> Dict[str, Any]:
        with open(self.schema_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

    def _init_db(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS nodes (
                    id TEXT PRIMARY KEY,
                    entity_type TEXT NOT NULL,
                    label TEXT NOT NULL,
                    properties TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS edges (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,
                    target TEXT NOT NULL,
                    relation TEXT NOT NULL,
                    metadata TEXT NOT NULL,
                    UNIQUE(source, target, relation)
                )
                """
            )
            conn.commit()

    def _load_from_db(self) -> None:
        self.graph.clear()
        with sqlite3.connect(self.db_path) as conn:
            for row in conn.execute("SELECT id, entity_type, label, properties, updated_at FROM nodes"):
                self.graph.add_node(
                    row[0],
                    entity_type=row[1],
                    label=row[2],
                    properties=json.loads(row[3]),
                    updated_at=row[4],
                )
            for row in conn.execute("SELECT source, target, relation, metadata FROM edges"):
                self.graph.add_edge(row[0], row[1], key=row[2], relation=row[2], metadata=json.loads(row[3]))

    def is_empty(self) -> bool:
        return self.graph.number_of_nodes() == 0

    def clear_all(self) -> None:
        self.graph.clear()
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("DELETE FROM edges")
            conn.execute("DELETE FROM nodes")
            conn.commit()

    def validate_node(self, node: OntologyNode) -> None:
        entity_specs = self.schema.get("entity_types", {})
        if node.entity_type not in entity_specs:
            raise ValueError(f"Unknown entity_type '{node.entity_type}'. Allowed: {list(entity_specs.keys())}")
        required = entity_specs[node.entity_type].get("required_fields", [])
        missing = [field for field in required if field not in node.properties or node.properties[field] in (None, "")]
        if missing:
            raise ValueError(f"Schema violation for {node.entity_type}: missing required fields {missing}")

    def validate_edge(self, edge: OntologyEdge) -> None:
        edge_specs = self.schema.get("edge_types", {})
        if edge.relation not in edge_specs:
            raise ValueError(f"Unknown relation '{edge.relation}'. Allowed: {list(edge_specs.keys())}")
        if edge.source not in self.graph or edge.target not in self.graph:
            raise ValueError(f"Both endpoints must exist: {edge.source} -> {edge.target}")
        src_type = self.graph.nodes[edge.source]["entity_type"]
        tgt_type = self.graph.nodes[edge.target]["entity_type"]
        rule = edge_specs[edge.relation]
        if src_type != rule["from"] or tgt_type != rule["to"]:
            raise ValueError(
                f"Edge '{edge.relation}' requires {rule['from']} -> {rule['to']}, got {src_type} -> {tgt_type}"
            )

    def upsert_node_sync(self, node: OntologyNode) -> Dict[str, Any]:
        self.validate_node(node)
        self.graph.add_node(
            node.id,
            entity_type=node.entity_type,
            label=node.label,
            properties=node.properties,
            updated_at=node.updated_at,
        )
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO nodes (id, entity_type, label, properties, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (node.id, node.entity_type, node.label, json.dumps(node.properties), node.updated_at),
            )
            conn.commit()
        return self._serialize_node(node.id)

    def upsert_edge_sync(self, edge: OntologyEdge) -> Dict[str, Any]:
        self.validate_edge(edge)
        self.graph.add_edge(edge.source, edge.target, key=edge.relation, relation=edge.relation, metadata=edge.metadata)
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO edges (source, target, relation, metadata)
                VALUES (?, ?, ?, ?)
                """,
                (edge.source, edge.target, edge.relation, json.dumps(edge.metadata)),
            )
            conn.commit()
        return edge.model_dump()

    async def upsert_node(self, node: OntologyNode) -> Dict[str, Any]:
        async with self._lock:
            return self.upsert_node_sync(node)

    async def upsert_edge(self, edge: OntologyEdge) -> Dict[str, Any]:
        async with self._lock:
            return self.upsert_edge_sync(edge)

    def resolve_entity(self, query: str) -> List[Dict[str, Any]]:
        q = query.lower().strip()
        tokens = [t for t in q.replace("-", " ").split() if len(t) > 1]
        scored = []
        for nid, data in self.graph.nodes(data=True):
            haystack = f"{nid} {data['label']} {data['entity_type']} {json.dumps(data['properties'])}".lower()
            score = 0
            if q in haystack:
                score += 10
            for t in tokens:
                if t in haystack:
                    score += 3
            if score > 0:
                scored.append((score, self._serialize_node(nid)))
        scored.sort(key=lambda x: x[0], reverse=True)
        return [item for _, item in scored[:5]]

    def traverse(self, entity_id: str, hops: int = 2) -> Dict[str, Any]:
        if entity_id not in self.graph:
            matches = self.resolve_entity(entity_id)
            if not matches:
                return {"error": f"Entity '{entity_id}' not found in ontology."}
            entity_id = matches[0]["id"]

        undirected = self.graph.to_undirected()
        visited = set(nx.single_source_shortest_path_length(undirected, entity_id, cutoff=min(hops, 3)).keys())
        sub = self.graph.subgraph(visited)
        nodes = [self._serialize_node(n) for n in sub.nodes()]
        edges = [
            {"source": u, "target": v, "relation": d["relation"], "metadata": d.get("metadata", {})}
            for u, v, d in sub.edges(data=True)
        ]
        return {"root": entity_id, "hops": hops, "nodes": nodes, "edges": edges}

    def export_full_graph(self) -> Dict[str, Any]:
        return {
            "domain": self.schema.get("domain"),
            "entity_colors": {k: v.get("color", "#64748b") for k, v in self.schema.get("entity_types", {}).items()},
            "nodes": [self._serialize_node(n) for n in self.graph.nodes()],
            "edges": [
                {"source": u, "target": v, "relation": d["relation"], "metadata": d.get("metadata", {})}
                for u, v, d in self.graph.edges(data=True)
            ],
        }

    def _serialize_node(self, node_id: str) -> Dict[str, Any]:
        d = self.graph.nodes[node_id]
        color = self.schema.get("entity_types", {}).get(d["entity_type"], {}).get("color", "#64748b")
        return {
            "id": node_id,
            "entity_type": d["entity_type"],
            "label": d["label"],
            "color": color,
            "properties": d["properties"],
            "updated_at": d["updated_at"],
        }