"""Node event_mapper: the key market events of the retrieved documents."""
from __future__ import annotations

import logging
from typing import List, Dict, Any

from ..prompts import event_extraction_prompt
from ..state import MarketReportState
from ..runtime import llm_client

logger = logging.getLogger(__name__)


def node_event_mapper(state: MarketReportState) -> dict:
    """Nodo: Estrae eventi dai documenti."""
    logger.info("[EventMapper] Extracting events")
    
    documents = state.get("documents", [])
    llm = llm_client(state)
    trace = llm.tracer
    
    if not documents:
        trace.record_skip(
            node="event_mapper",
            operation="market_monitor.event_extraction.v1",
            reason="no_contextual_documents",
        )
        # Fallback events
        events = [{
            "event_id": "evt_fallback",
            "category": "economic",
            "statement": f"Ongoing price increases in {state['country']} due to economic factors.",
            "location": state["country"],
            "date": state["time_period"] + "-01",
            "source_ids": []
        }]
        return {
            "events": events,
            "llm_diagnostics": trace.snapshot(),
            "current_node": "event_mapper",
        }
    
    # Prepare context with public S# labels (never internal provider doc_ids)
    alias_to_label: Dict[str, str] = {}
    context_lines: List[str] = []
    for idx, doc in enumerate(documents[:5], start=1):
        raw_label = str(doc.get("label") or "").strip()
        label = raw_label if raw_label.startswith("S") and raw_label[1:].isdigit() else f"S{idx}"
        alias_to_label[label] = label
        for key in ("doc_id", "source_id", "provider_document_id"):
            val = str(doc.get(key) or "").strip()
            if val:
                alias_to_label[val] = label
        doc_date = str(doc.get("published_date") or doc.get("date") or "").strip()
        doc_content = str(doc.get("content") or "").strip()[:500]
        context_lines.append(f"[{label}] {doc_date}: {doc_content}")
    context = "\n\n".join(context_lines)

    prompt = event_extraction_prompt(state['country'], context)
    
    def _validate_events(result: Dict[str, Any]) -> List[Dict[str, Any]]:
        events = result.get("events")
        if not isinstance(events, list):
            raise ValueError("events must be a list")
        for index, event in enumerate(events):
            if not isinstance(event, dict):
                raise ValueError(f"events[{index}] must be an object")
            for field in ("event_id", "category", "statement", "location", "date"):
                if not str(event.get(field) or "").strip():
                    raise ValueError(f"events[{index}].{field} is required")
            if not isinstance(event.get("source_ids"), list):
                raise ValueError(f"events[{index}].source_ids must be a list")
        return events

    traced = llm.generate_json(
        prompt=prompt,
        node="event_mapper",
        operation="market_monitor.event_extraction.v1",
        artifact_type="context",
        artifact_id="events",
        validator=_validate_events,
    )
    events = traced.value
    for event in events:
        cleaned_ids: List[str] = []
        for raw_id in event.get("source_ids") or []:
            key = str(raw_id or "").strip().strip("[]")
            mapped = alias_to_label.get(key)
            if mapped and mapped not in cleaned_ids:
                cleaned_ids.append(mapped)
        event["source_ids"] = cleaned_ids
    llm_calls = 1
    
    if not events:
        events = [{
            "event_id": "evt_fallback",
            "category": "economic",
            "statement": f"Market conditions in {state['country']} remain challenging.",
            "location": state["country"],
            "date": state["time_period"] + "-01",
            "source_ids": []
        }]
    
    return {
        "events": events,
        "llm_calls": state.get("llm_calls", 0) + llm_calls,
        "llm_diagnostics": trace.snapshot(),
        "current_node": "event_mapper"
    }
