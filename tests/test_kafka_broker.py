"""Kafka path against a real Kafka-protocol broker over TCP.

The broker is librdkafka's built-in mock cluster (3 brokers, started in-process by the
`test.mock.num.brokers` setting). The producer and consumer are the real confluent_kafka clients
used in production, talking the Kafka wire protocol over localhost sockets: metadata, partitioning,
consumer-group rebalance and committed offsets are all real. What is NOT tested here is the Apache
Kafka server itself (the Docker image could not be pulled in the build environment); the first
broker run on EC2 is covered by scripts/smoke_test.sh.
"""
import json
import logging
import re
import time

import pytest

ck = pytest.importorskip("confluent_kafka")
from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402

from evsg.sources.sink import LocalSink  # noqa: E402
from evsg.streaming.consumer import BatchWriter, consume_to_sink, consume_until_complete  # noqa: E402
from evsg.streaming.envelope import make_event  # noqa: E402
from evsg.streaming.producer import publish_jsonl  # noqa: E402
from evsg.streaming.cli import topic_partitions  # noqa: E402


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


@pytest.fixture
def broker():
    cap = _Capture()
    lg = logging.getLogger(f"mock-{time.time_ns()}")
    lg.addHandler(cap)
    lg.setLevel(logging.DEBUG)
    owner = Producer({"test.mock.num.brokers": 3, "logger": lg, "debug": "mock"})
    boot, t0 = None, time.time()
    while boot is None and time.time() - t0 < 15:
        owner.poll(0.2)
        for line in cap.lines:
            m = re.search(r"bootstrap.servers=(\S+)", line)
            if m:
                boot = m.group(1)
    assert boot, "mock cluster did not start"
    yield boot
    del owner


def _consumer(boot, group):
    return Consumer({"bootstrap.servers": boot, "group.id": group, "auto.offset.reset": "earliest",
                     "enable.auto.commit": False, "session.timeout.ms": 6000})


def _committed(boot, group, topic, n):
    c = _consumer(boot, group)
    try:
        return {tp.partition: tp.offset for tp in c.committed([TopicPartition(topic, p) for p in range(n)], timeout=10)}
    finally:
        c.close()


def test_produce_then_consume_until_every_partition_ends(broker, tmp_path):
    topic = "news.e2e"
    src = tmp_path / "news.jsonl"
    src.write_text("\n".join(json.dumps({"id": f"n{i}", "title": f"Transport strike day {i} in Pune"}) for i in range(25)) + "\n")
    prod = Producer({"bootstrap.servers": broker, "acks": "all", "enable.idempotence": True})
    prod.produce(topic, value=b"{}")        # creates the topic so metadata reports its partitions
    prod.flush(10)
    parts = topic_partitions(prod, topic, 3)
    assert parts >= 2
    r = publish_jsonl(prod, topic, src, "test", "run1", parts)
    assert r["sent"] == 25
    c = _consumer(broker, "batch")
    c.subscribe([topic])
    try:
        out = consume_until_complete(c, BatchWriter(tmp_path / "out"), parts, batch_size=10, idle_timeout=20)
    finally:
        c.close()
    assert out["stopped_because"] == "all_partitions_ended"
    rows = [json.loads(line) for f in sorted((tmp_path / "out").glob("*.jsonl")) for line in f.read_text().splitlines()]
    assert {r["payload"]["id"] for r in rows if "payload" in r} == {f"n{i}" for i in range(25)}


def test_follow_consumer_commits_only_after_durable_write_and_replays_after_a_crash(broker, tmp_path):
    topic, group = "news.follow", "to-s3"
    prod = Producer({"bootstrap.servers": broker, "acks": "all", "enable.idempotence": True})
    events = [make_event({"id": f"a{i}", "title": f"Port congestion at JNPT {i}"}, "t", "r1", i) for i in range(12)]
    for e in events:
        prod.produce(topic, key=e["event_id"], value=json.dumps(e).encode())
    prod.produce(topic, key=events[0]["event_id"], value=json.dumps(events[0]).encode())   # a duplicate
    prod.produce(topic, key="bad", value=b"not json")                                      # poison message
    assert prod.flush(10) == 0
    parts = topic_partitions(prod, topic, 3)

    class FailingSink(LocalSink):
        def put_if_absent(self, *a, **k):
            raise OSError("S3 unavailable")

    # 1) the sink fails: the consumer raises and commits NOTHING
    c = _consumer(broker, group)
    c.subscribe([topic])
    with pytest.raises(OSError):
        consume_to_sink(c, FailingSink(tmp_path / "s3"), max_batch=1000, max_wait_s=3, max_batches=1, idle_stop_s=15)
    c.close()
    assert all(off < 0 for off in _committed(broker, group, topic, parts).values())   # no committed offsets

    # 2) restart with a working sink: everything is re-read and stored, then committed
    sink = LocalSink(tmp_path / "s3")
    c = _consumer(broker, group)
    c.subscribe([topic])
    stats = consume_to_sink(c, sink, max_batch=1000, max_wait_s=3, max_batches=1, today=lambda: "2026-11-28", idle_stop_s=15)
    c.close()
    assert stats["written_events"] == 12 and stats["duplicates_skipped"] == 1 and stats["bad_messages"] == 1
    assert stats["commits"] == 1
    stored = [json.loads(line) for f in (tmp_path / "s3").rglob("part-*.jsonl") if "bronze" in f.parts
              for line in f.read_text().splitlines()]
    assert sorted(e["payload"]["id"] for e in stored) == sorted(f"a{i}" for i in range(12))
    assert list((tmp_path / "s3" / "quarantine").rglob("*.jsonl"))                     # poison message kept aside
    assert sum(_committed(broker, group, topic, parts).values()) == 14                 # all 14 messages committed

    # 3) a second run of the same group finds nothing new
    c = _consumer(broker, group)
    c.subscribe([topic])
    again = consume_to_sink(c, sink, max_batch=1000, max_wait_s=2, max_batches=1, idle_stop_s=8)
    c.close()
    assert again["messages"] == 0


def test_replaying_uncommitted_offsets_does_not_duplicate_objects(broker, tmp_path):
    """Crash AFTER the write but BEFORE the commit: the replay names the same objects (offset ranges)
    and the sink keeps the first copy, so the lake holds each event once."""
    topic = "news.replay"
    prod = Producer({"bootstrap.servers": broker, "acks": "all"})
    for i in range(6):
        e = make_event({"id": f"r{i}", "title": "Flood in Chennai"}, "t", "r", i)
        prod.produce(topic, key=e["event_id"], value=json.dumps(e).encode())
    prod.flush(10)
    sink = LocalSink(tmp_path / "s3")

    class NoCommit:
        def __init__(self, c): self.c = c
        def poll(self, t): return self.c.poll(t)
        def commit(self, asynchronous=False): pass                  # simulated crash before the commit

    c = _consumer(broker, "replay")
    c.subscribe([topic])
    first = consume_to_sink(NoCommit(c), sink, max_batch=100, max_wait_s=3, max_batches=1, today=lambda: "2026-11-28", idle_stop_s=15)
    c.close()
    c = _consumer(broker, "replay")
    c.subscribe([topic])
    second = consume_to_sink(c, sink, max_batch=100, max_wait_s=3, max_batches=1, today=lambda: "2026-11-28", idle_stop_s=15)
    c.close()
    assert {o["write"] for o in first["objects"]} == {"written"}
    assert {o["write"] for o in second["objects"]} == {"exists"}
    assert sorted(o["key"] for o in first["objects"]) == sorted(o["key"] for o in second["objects"])
    files = list((tmp_path / "s3").rglob("part-*.jsonl"))
    assert sum(len(f.read_text().splitlines()) for f in files) == 6


def test_gdelt_poller_publishes_each_article_once(broker, tmp_path):
    import io
    from pathlib import Path
    from evsg.sources.base import HttpClient
    from evsg.streaming.gdelt_poller import poll_once
    body = (Path(__file__).parent / "fixtures" / "gdelt_artlist.json").read_bytes()

    class R(io.BytesIO):
        headers = {}
        def __enter__(self): return self
        def __exit__(self, *a): return False
    client = HttpClient(opener=lambda req, timeout: R(body))
    client.min_interval_s["api.gdeltproject.org"] = 0
    prod = Producer({"bootstrap.servers": broker, "acks": "all"})
    seen = set()
    a = poll_once(client, prod, "news.gdelt", "p1", seen, queries={"q": "strike"})
    b = poll_once(client, prod, "news.gdelt", "p2", seen, queries={"q": "strike"})
    assert a == {"sent": 3, "skipped_already_sent": 0} and b == {"sent": 0, "skipped_already_sent": 3}
