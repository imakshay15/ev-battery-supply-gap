"""Publish news items (one JSON object per line) to Kafka.

The Kafka client is passed in, so tests use a fake. In production it is a
confluent_kafka.Producer. After the last record the producer sends one END marker to
EVERY partition, so a consumer can tell when each partition is finished.
"""
from __future__ import annotations

import json
from pathlib import Path

from evsg.streaming.envelope import make_end_marker, make_event


class DeliveryError(RuntimeError):
    pass


def publish_jsonl(producer, topic: str, path: Path, source: str, run_id: str, partitions: int) -> dict:
    failures: list[str] = []

    def on_delivery(err, msg):  # called by the client when Kafka confirms or rejects a record
        if err is not None:
            failures.append(str(err))

    sent = 0
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            event = make_event(json.loads(line), source, run_id, sent)
            producer.produce(topic, key=event["event_id"], value=json.dumps(event).encode(), callback=on_delivery)
            sent += 1
            producer.poll(0)
    for p in range(partitions):
        marker = make_end_marker(run_id, p, sent)
        producer.produce(topic, value=json.dumps(marker).encode(), partition=p, callback=on_delivery)
    producer.flush()
    if failures:
        raise DeliveryError(f"{len(failures)} record(s) were not delivered: {failures[:3]}")
    return {"sent": sent, "partitions": partitions, "run_id": run_id}
