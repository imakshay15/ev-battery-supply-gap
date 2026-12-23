"""Procurement stream: CSV rows -> Kafka topic -> S3 Bronze (replaces the project's kafka-python producer/consumer).

The producer sends one event per CSV row, then one END marker per partition. The consumer is the same
at-least-once Kafka-to-S3 writer the news stream uses (evsg.streaming.consumer.consume_to_sink): objects are
named by offset range and written with If-None-Match, offsets are committed only after the objects exist.
It stops once every partition has delivered this run's END marker.
"""
from __future__ import annotations

import csv
import gzip
import json
import time
from pathlib import Path

from evsg.streaming.consumer import consume_to_sink
from evsg.streaming.envelope import END_MARKER, event_id_for, make_end_marker

TOPIC = "untrade.procurement.events"
EVENT_TYPE = "procurement_shipment"
SOURCE = "untrade_procurement_csv"
STREAM_PREFIX = "bronze/untrade/procurement_stream"
# One day is enough: every run is consumed to S3 straight away. Hourly segments let Kafka delete old data.
TOPIC_CONFIG = {"retention.ms": str(24 * 3600 * 1000), "segment.ms": str(3600 * 1000), "cleanup.policy": "delete"}

csv.field_size_limit(10 * 1024 * 1024)


def iter_csv(path: Path):
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8-sig", newline="") as fh:
        yield from csv.DictReader(fh)


def ensure_topic(admin, topic: str = TOPIC, partitions: int = 3) -> str:
    from confluent_kafka.admin import NewTopic
    if topic in admin.list_topics(timeout=10).topics:
        return "exists"
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1, config=TOPIC_CONFIG)])[topic]
    fut.result(timeout=30)
    return "created"


def publish_rows(producer, topic: str, rows, run_id: str, partitions: int, source: str = SOURCE) -> dict:
    failures: list[str] = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(str(err))

    sent = 0
    for row in rows:
        event = {"event_id": event_id_for(source, row), "event_type": EVENT_TYPE, "source": source,
                 "run_id": run_id, "seq": sent, "payload": row}
        while True:
            try:
                producer.produce(topic, key=event["event_id"], value=json.dumps(event, ensure_ascii=False).encode(),
                                 callback=on_delivery)
                break
            except BufferError:          # local queue full: let the client deliver, then retry
                producer.poll(0.5)
        sent += 1
        producer.poll(0)
    for p in range(partitions):
        producer.produce(topic, value=json.dumps(make_end_marker(run_id, p, sent)).encode(), partition=p,
                         callback=on_delivery)
    producer.flush()
    if failures:
        raise RuntimeError(f"{len(failures)} event(s) were not delivered: {failures[:3]}")
    return {"sent": sent, "partitions": partitions, "run_id": run_id}


class EndWatcher:
    """Wraps a Kafka consumer and notes this run's END markers, so consume_to_sink can stop after the last one."""

    def __init__(self, consumer, run_id: str, partitions: int):
        self.c, self.run_id, self.partitions, self.ended = consumer, run_id, partitions, set()

    def poll(self, timeout):
        msg = self.c.poll(timeout)
        if msg is not None and not msg.error():
            try:
                e = json.loads(msg.value())
                if isinstance(e, dict) and e.get("event_type") == END_MARKER and e.get("run_id") == self.run_id:
                    self.ended.add(msg.partition())
            except (ValueError, TypeError):
                pass
        return msg

    def commit(self, *a, **kw):
        return self.c.commit(*a, **kw)

    @property
    def done(self) -> bool:
        return len(self.ended) >= self.partitions


def consume_run(consumer, sink, run_id: str, partitions: int, max_batch: int = 5000, idle_stop_s: float = 120.0,
                today=None) -> dict:
    w = EndWatcher(consumer, run_id, partitions)
    stats = consume_to_sink(w, sink, prefix=f"{STREAM_PREFIX}/run_id={run_id}", max_batch=max_batch, max_wait_s=30,
                            should_stop=lambda: w.done, idle_stop_s=idle_stop_s, today=today,
                            quarantine_prefix="quarantine/untrade_procurement_stream", compress=True)
    stats["end_markers_for_run"] = sorted(w.ended)
    stats["complete"] = w.done
    return stats


def stream_csv(broker: str, sink, csv_path: Path, run_id: str, partitions: int = 3, topic: str = TOPIC) -> dict:
    """Create the topic if needed, publish every CSV row, then consume this run to the sink."""
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient
    t0 = time.monotonic()
    topic_state = ensure_topic(AdminClient({"bootstrap.servers": broker}), topic, partitions)
    md = AdminClient({"bootstrap.servers": broker}).list_topics(topic, timeout=10).topics[topic]
    partitions = len(md.partitions)
    producer = Producer({"bootstrap.servers": broker, "acks": "all", "enable.idempotence": True,
                         "compression.type": "lz4", "linger.ms": 50, "queue.buffering.max.messages": 200000})
    produced = publish_rows(producer, topic, iter_csv(csv_path), run_id, partitions)
    t1 = time.monotonic()
    consumer = Consumer({"bootstrap.servers": broker, "group.id": "evsg-untrade-to-s3", "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "enable.auto.offset.store": True})
    consumer.subscribe([topic])
    try:
        consumed = consume_run(consumer, sink, run_id, partitions)
    finally:
        consumer.close()
    consumed.pop("objects", None)
    out = {"topic": topic, "topic_state": topic_state, "produced": produced, "consumed": consumed,
           "produce_seconds": round(t1 - t0, 1), "consume_seconds": round(time.monotonic() - t1, 1)}
    if not consumed["complete"]:
        raise RuntimeError(f"stream incomplete: END markers from partitions {consumed['end_markers_for_run']} of {partitions}")
    return out
