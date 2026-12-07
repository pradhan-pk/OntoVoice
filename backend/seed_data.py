from typing import Any, Dict, List
from backend.ontology_engine import OntologyEdge, OntologyEngine, OntologyNode


RESEARCH_DOCUMENTS: List[Dict[str, Any]] = [
    {
        "doc_id": "doc_q4_fx_p14",
        "source": "Q4_FX_Outlook.pdf",
        "page": 14,
        "title": "USD-INR 6M Forward Curve & Auto Exporter Hedging Strategy",
        "text": (
            "With RBI actively smoothing spot volatility around 84.40-84.90, 6M USD-INR annualized forward "
            "premia are trading near 2.15% (92-98 paisa forward points). For large Indian auto OEMs like Tata Motors "
            "carrying $35M-$50M unhedged receivables, layering 50% plain vanilla forwards with 50% zero-cost collars "
            "locks downside protection while capturing up to 60 bps upside."
        ),
        "tags": ["tata motors", "usd-inr", "6m", "forward", "hedge", "collar", "rbi", "fx"],
    },
    {
        "doc_id": "doc_q4_fx_p19",
        "source": "Q4_FX_Outlook.pdf",
        "page": 19,
        "title": "EUR-INR & GBP-INR Cross-Currency Hedging Desk Note",
        "text": (
            "JLR UK and European supply chain flows expose Tata Motors group treasury to GBP-INR and EUR-INR "
            "quarter-end spikes. Structuring Desk recommends participating forwards for 3M-6M tenors above $15M notional "
            "with preferential credit value adjustment (CVA) spread of 5-7 bps for Tier-1 corporate accounts."
        ),
        "tags": ["jlr", "gbp-inr", "eur-inr", "tata motors", "structuring", "spread", "cva"],
    },
    {
        "doc_id": "doc_rates_p07",
        "source": "India_Rates_Q4_Brief.pdf",
        "page": 7,
        "title": "SOFR vs MIFOR Cross-Currency Swap Opportunities for Reliance & Infra Clients",
        "text": (
            "Reliance Industries and domestic infrastructure borrowers face elevated USD floating debt costs. "
            "Swapping 3Y SOFR liabilities into fixed INR via MIFOR-linked cross-currency swaps saves an estimated "
            "35-45 bps on all-in funding cost ahead of Q1 fiscal refinancing."
        ),
        "tags": ["reliance", "sofr", "mifor", "swap", "rates", "refinancing"],
    },
]


def seed_ontology(engine: OntologyEngine, force: bool = False) -> None:
    if not force and not engine.is_empty():
        return
    if force:
        engine.clear_all()

    nodes = [
        OntologyNode(
            id="client_tata_motors",
            entity_type="Client",
            label="Tata Motors Ltd.",
            properties={
                "name": "Tata Motors Ltd.",
                "sector": "Automotive & EV",
                "tier": "Tier-1 Corporate",
                "rm_owner": "Pritish Pradhan",
                "treasury_head": "Rajeshwar Rao (VP Treasury)",
                "credit_limit_usd_m": 120.0,
            },
        ),
        OntologyNode(
            id="mandate_tm_88",
            entity_type="Mandate",
            label="Mandate #TM-88",
            properties={
                "code": "TM-88",
                "title": "FY26 Export Receivables FX Hedging Programme",
                "status": "ACTIVE",
                "value_usd_m": 75.0,
                "target_spread_bps": 6,
            },
        ),
        OntologyNode(
            id="exp_tm_usdinr_6m",
            entity_type="FXExposure",
            label="USD-INR 6M ($42M)",
            properties={
                "currency_pair": "USD-INR",
                "tenor": "6M",
                "amount_usd_m": 42.0,
                "hedge_ratio_pct": 40,
                "unhedged_usd_m": 25.2,
                "indicative_fwd_rate": 85.42,
            },
        ),
        OntologyNode(
            id="ticket_fx_9042",
            entity_type="DealTicket",
            label="Ticket #FX-9042",
            properties={
                "ticket_code": "FX-9042",
                "currency_pair": "USD-INR",
                "tenor": "6M",
                "notional_usd_m": 15.0,
                "priority": "MEDIUM",
                "status": "OPEN_PRICING",
                "desk": "Mumbai FX Structuring",
            },
        ),
        OntologyNode(
            id="report_q4_fx",
            entity_type="ResearchReport",
            label="Q4_FX_Outlook.pdf",
            properties={
                "filename": "Q4_FX_Outlook.pdf",
                "title": "Q4 Asia FX Outlook: USD-INR Forward Strategy",
                "published_date": "2026-11-28",
                "key_call": "Layer 50% 6M USD-INR forwards + 50% zero-cost collars around 85.40",
            },
        ),
        OntologyNode(
            id="client_reliance",
            entity_type="Client",
            label="Reliance Industries",
            properties={
                "name": "Reliance Industries Ltd.",
                "sector": "Energy & Telecom",
                "tier": "Tier-1 Strategic",
                "rm_owner": "Pritish Pradhan",
                "credit_limit_usd_m": 300.0,
            },
        ),
        OntologyNode(
            id="exp_ril_sofr_3y",
            entity_type="FXExposure",
            label="USD-SOFR 3Y ($110M)",
            properties={
                "currency_pair": "USD-INR",
                "tenor": "3Y",
                "amount_usd_m": 110.0,
                "hedge_ratio_pct": 65,
                "unhedged_usd_m": 38.5,
            },
        ),
    ]

    for n in nodes:
        engine.upsert_node_sync(n)

    edges = [
        OntologyEdge(source="client_tata_motors", target="mandate_tm_88", relation="HAS_MANDATE"),
        OntologyEdge(source="client_tata_motors", target="exp_tm_usdinr_6m", relation="HAS_EXPOSURE"),
        OntologyEdge(source="client_tata_motors", target="ticket_fx_9042", relation="LINKED_TICKET"),
        OntologyEdge(source="exp_tm_usdinr_6m", target="report_q4_fx", relation="CITED_IN", metadata={"page": 14}),
        OntologyEdge(source="mandate_tm_88", target="report_q4_fx", relation="REFERENCES_REPORT", metadata={"page": 19}),
        OntologyEdge(source="client_reliance", target="exp_ril_sofr_3y", relation="HAS_EXPOSURE"),
    ]

    for e in edges:
        engine.upsert_edge_sync(e)