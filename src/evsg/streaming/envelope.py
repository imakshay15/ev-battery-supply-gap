"""Event envelope shared by the producer and the consumer."""
from __future__ import annotations

import hashlib
import json

END_MARKER = "END_OF_STREAM"


def event_id_for(source: str, record: dict) -> str:
    """Same input always gives the same id, so replays can be de-duplicated safely."""
    canonical = json.dumps(record, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(f"{source}|{canonical}".encode()).hexdigest()[:32]


def make_event(record: dict, source: str, run_id: str, seq: int) -> dict:
    return {"event_id": event_id_for(source, record), "event_type": "news_item", "source": source,
            "run_id": run_id, "seq": seq, "payload": record}


def make_end_marker(run_id: str, partition: int, count: int) -> dict:
    return {"event_type": END_MARKER, "run_id": run_id, "partition": partition, "sent_count": count}
