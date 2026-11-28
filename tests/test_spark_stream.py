import json

from evsg.streaming.envelope import make_event
from evsg.streaming.spark_stream import run_stream

ITEMS = [
    {"id": "1", "published_at": "2026-11-20T08:00:00Z", "title": "Transport workers announce three-day strike in Pune", "text": "", "source": "x"},
    {"id": "2", "published_at": "2026-11-21T08:00:00Z", "title": "Flooding near Chennai disrupts roads", "text": "for 2 days", "source": "x"},
    {"id": "3", "published_at": "2026-11-22T08:00:00Z", "title": "Company unveils new scooter", "text": "", "source": "x"},
]


def test_stream_classifies_and_drops_irrelevant_items(spark, tmp_path):
    inbox = tmp_path / "in"
    inbox.mkdir()
    lines = [json.dumps(make_event(i, "news", "run1", n)) for n, i in enumerate(ITEMS)]
    lines.append(json.dumps({"event_type": "END_OF_STREAM", "run_id": "run1", "partition": 0, "sent_count": 3}))
    (inbox / "batch1.jsonl").write_text("\n".join(lines) + "\n")
    out = tmp_path / "out"
    run_stream(spark, "files", str(inbox), out, tmp_path / "ckpt")
    rows = [json.loads(line) for f in out.glob("part-*") if f.suffix != ".crc" for line in f.read_text().splitlines() if line]
    got = {r["location"]: r for r in rows}
    assert set(got) == {"Pune", "Chennai"}
    assert got["Pune"]["event_type"] == "Transport Strike" and got["Pune"]["severity"] == "High" and got["Pune"]["duration_days"] == 3
    assert got["Chennai"]["event_type"] == "Flood" and got["Chennai"]["severity"] == "Medium"
