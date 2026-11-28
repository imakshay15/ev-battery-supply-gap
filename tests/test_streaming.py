import json

import pytest

from evsg.streaming.consumer import BatchWriter, consume_until_complete
from evsg.streaming.envelope import END_MARKER, event_id_for, make_event
from evsg.streaming.producer import DeliveryError, publish_jsonl
from evsg.streaming.s3_upload import UploadError, upload_dir


class FakeProducer:
    def __init__(self, fail=False):
        self.sent, self.fail, self._cbs = [], fail, []

    def produce(self, topic, value=None, key=None, partition=None, callback=None):
        self.sent.append({"topic": topic, "key": key, "value": json.loads(value), "partition": partition})
        self._cbs.append(callback)

    def poll(self, t):
        pass

    def flush(self):
        for cb in self._cbs:
            if cb:
                cb("boom" if self.fail else None, None)


class Msg:
    def __init__(self, value, partition, err=None):
        self._v, self._p, self._e = json.dumps(value).encode(), partition, err

    def value(self): return self._v
    def partition(self): return self._p
    def error(self): return self._e


class FakeConsumer:
    def __init__(self, msgs):
        self.msgs, self.commits = list(msgs), 0

    def poll(self, timeout):
        return self.msgs.pop(0) if self.msgs else None

    def commit(self, asynchronous=False):
        self.commits += 1


def _events(n, source="t"):
    return [make_event({"title": f"item {i}"}, source, "run1", i) for i in range(n)]


def _end(p):
    return {"event_type": END_MARKER, "run_id": "run1", "partition": p}


class Clock:
    def __init__(self): self.t = 0.0
    def __call__(self): self.t += 1.0; return self.t


def test_event_ids_are_deterministic_and_content_based():
    assert event_id_for("a", {"x": 1}) == event_id_for("a", {"x": 1})
    assert event_id_for("a", {"x": 1}) != event_id_for("a", {"x": 2})
    assert event_id_for("a", {"x": 1}) != event_id_for("b", {"x": 1})


def test_producer_sends_events_then_one_end_marker_per_partition(tmp_path):
    f = tmp_path / "news.jsonl"
    f.write_text("\n".join(json.dumps({"title": f"t{i}"}) for i in range(5)) + "\n\n")
    p = FakeProducer()
    r = publish_jsonl(p, "topic", f, "news", "run1", partitions=3)
    assert r["sent"] == 5
    markers = [m for m in p.sent if m["value"]["event_type"] == END_MARKER]
    assert sorted(m["partition"] for m in markers) == [0, 1, 2]
    assert all(m["value"]["sent_count"] == 5 for m in markers)


def test_producer_raises_when_kafka_rejects_a_record(tmp_path):
    f = tmp_path / "news.jsonl"
    f.write_text(json.dumps({"title": "x"}) + "\n")
    with pytest.raises(DeliveryError):
        publish_jsonl(FakeProducer(fail=True), "topic", f, "news", "run1", partitions=1)


def test_consumer_waits_for_end_marker_from_every_partition(tmp_path):
    ev = _events(4)
    msgs = [Msg(ev[0], 0), Msg(_end(0), 0), Msg(ev[1], 1), Msg(ev[2], 2), Msg(_end(1), 1), Msg(ev[3], 2), Msg(_end(2), 2)]
    c = FakeConsumer(msgs)
    r = consume_until_complete(c, BatchWriter(tmp_path), expected_partitions=3, batch_size=10, idle_timeout=5, clock=Clock())
    assert r["stopped_because"] == "all_partitions_ended"
    assert r["written"] == 4  # the old bug: stopping at the first end marker would have lost 3 of these


def test_consumer_stops_on_idle_timeout_if_a_partition_never_ends(tmp_path):
    c = FakeConsumer([Msg(_events(1)[0], 0), Msg(_end(0), 0)])
    r = consume_until_complete(c, BatchWriter(tmp_path), expected_partitions=2, idle_timeout=3, clock=Clock())
    assert r["stopped_because"] == "idle_timeout" and r["written"] == 1


def test_consumer_skips_duplicates_and_commits_after_writing(tmp_path):
    e = _events(1)[0]
    c = FakeConsumer([Msg(e, 0), Msg(e, 0), Msg(_end(0), 0)])
    w = BatchWriter(tmp_path)
    r = consume_until_complete(c, w, expected_partitions=1, batch_size=1, clock=Clock())
    assert r["written"] == 1 and r["duplicates_skipped"] == 1
    assert c.commits >= 1
    assert not list(tmp_path.glob("*.tmp"))  # no half-written files left behind
    assert len(list(tmp_path.glob("*.jsonl"))) == 1


def test_consumer_batches_by_size(tmp_path):
    ev = _events(5)
    c = FakeConsumer([Msg(x, 0) for x in ev] + [Msg(_end(0), 0)])
    r = consume_until_complete(c, BatchWriter(tmp_path), expected_partitions=1, batch_size=2, clock=Clock())
    assert r["written"] == 5 and r["files"] == 3  # 2 + 2 + 1


def test_consumer_raises_on_kafka_error(tmp_path):
    with pytest.raises(RuntimeError):
        consume_until_complete(FakeConsumer([Msg({}, 0, err="broker down")]), BatchWriter(tmp_path), 1, clock=Clock())


class FakeS3:
    def __init__(self, truncate=False):
        self.objs, self.truncate = {}, truncate

    def put_object(self, Bucket, Key, Body):
        self.objs[(Bucket, Key)] = Body[:-1] if self.truncate else Body

    def head_object(self, Bucket, Key):
        return {"ContentLength": len(self.objs[(Bucket, Key)])}


def test_upload_verifies_sizes(tmp_path):
    (tmp_path / "a.jsonl").write_text("hello\n")
    assert upload_dir(FakeS3(), "bkt", "bronze/news", tmp_path) == ["bronze/news/a.jsonl"]
    with pytest.raises(UploadError):
        upload_dir(FakeS3(truncate=True), "bkt", "bronze/news", tmp_path)
