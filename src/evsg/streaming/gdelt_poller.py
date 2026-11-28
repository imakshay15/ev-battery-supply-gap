"""Poll GDELT for new articles and publish each one to Kafka as a news event (runs on EC2).

This is the genuinely event-like feed in the project: new articles appear continuously. Static
VAHAN/TradeStat files are NOT streamed. Each article becomes one envelope whose event_id is a hash
of its content, so republishing the same article gives the same id and downstream de-duplication
removes it. A small in-memory set also avoids republishing within one process.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone

from evsg.sources.base import HttpClient, parse_json
from evsg.sources.gdelt import DEFAULT_QUERIES, HOST, MIN_INTERVAL_S, URL, validate
from evsg.streaming.envelope import make_event

log = logging.getLogger("evsg.gdelt_poller")


def article_records(body: bytes) -> list[dict]:
    validate(body)
    out = []
    for a in parse_json(body, "gdelt").get("articles", []):
        ts = datetime.strptime(a["seendate"], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
        out.append({"id": a["url"], "url": a["url"], "published_at": ts.isoformat().replace("+00:00", "Z"),
                    "title": a.get("title", ""), "text": "", "source": f"gdelt:{a.get('domain', '')}"})
    return out


def poll_once(client: HttpClient, producer, topic: str, run_id: str, seen: set, queries=None, timespan="1h") -> dict:
    client.min_interval_s.setdefault(HOST, MIN_INTERVAL_S)
    sent = skipped = 0
    for qid, q in (queries or DEFAULT_QUERIES).items():
        body, _ = client.get(URL, {"query": q, "mode": "artlist", "format": "json", "maxrecords": 75,
                                   "timespan": timespan, "sort": "DateDesc"})
        for rec in article_records(body):
            if rec["url"] in seen:
                skipped += 1
                continue
            env = make_event(rec, "gdelt", run_id, sent)
            producer.produce(topic, key=env["event_id"], value=json.dumps(env).encode())
            producer.poll(0)
            seen.add(rec["url"])
            sent += 1
    remaining = producer.flush(30)
    if remaining:
        raise RuntimeError(f"{remaining} messages not delivered to Kafka")
    return {"sent": sent, "skipped_already_sent": skipped}


def run_forever(producer, topic: str, interval_s: int = 900, client: HttpClient | None = None) -> None:
    seen: set[str] = set()
    client = client or HttpClient()
    while True:
        run_id = "poll-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        try:
            log.info(json.dumps({"event": "gdelt_poll", "run_id": run_id, **poll_once(client, producer, topic, run_id, seen)}))
        except Exception as exc:  # noqa: BLE001 - keep polling; the error is logged
            log.error(json.dumps({"event": "gdelt_poll_failed", "run_id": run_id, "error": f"{type(exc).__name__}: {exc}"}))
        if len(seen) > 50_000:
            seen.clear()
        time.sleep(interval_s)
