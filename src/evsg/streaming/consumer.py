"""Read events from Kafka and write them to local JSONL batch files.

Fixes compared with a simple loop:
  * It stops only when an END marker has arrived from EVERY partition (or after an idle timeout).
  * Offsets are committed AFTER a batch file is safely written (at-least-once delivery).
  * Duplicate event ids are skipped, so a replay does not create duplicate rows.
  * Files are written to a temporary name and renamed, so a half-written file is never read.
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from evsg.streaming.envelope import END_MARKER


class BatchWriter:
    def __init__(self, out_dir: Path, prefix: str = "events"):
        self.out_dir, self.prefix, self.n_files = Path(out_dir), prefix, 0
        self.out_dir.mkdir(parents=True, exist_ok=True)

    def write(self, events: list[dict]) -> Path:
        self.n_files += 1
        final = self.out_dir / f"{self.prefix}_{self.n_files:05d}.jsonl"
        tmp = final.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            for e in events:
                fh.write(json.dumps(e, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)
        return final


def consume_until_complete(consumer, writer: BatchWriter, expected_partitions: int, batch_size: int = 500,
                           poll_timeout: float = 1.0, idle_timeout: float = 30.0, clock=time.monotonic) -> dict:
    seen_ids: set[str] = set()
    ended: set[int] = set()
    batch: list[dict] = []
    written = duplicates = bad = 0
    last_message = clock()
    reason = "idle_timeout"

    def flush():
        nonlocal batch, written
        if batch:
            writer.write(batch)
            written += len(batch)
            batch = []
        consumer.commit(asynchronous=False)  # only after the file exists

    while True:
        msg = consumer.poll(poll_timeout)
        if msg is None:
            if clock() - last_message > idle_timeout:
                break
            continue
        if msg.error():
            raise RuntimeError(f"Kafka error: {msg.error()}")
        last_message = clock()
        try:
            event = json.loads(msg.value())
        except (ValueError, TypeError):
            bad += 1
            continue
        if not isinstance(event, dict):
            bad += 1
            continue
        if event.get("event_type") == END_MARKER:
            ended.add(msg.partition())
            if len(ended) >= expected_partitions:
                reason = "all_partitions_ended"
                break
            continue
        if not event.get("event_id"):
            bad += 1          # malformed envelope: skipped and counted, never allowed to block the partition
            continue
        if event["event_id"] in seen_ids:
            duplicates += 1
            continue
        seen_ids.add(event["event_id"])
        batch.append(event)
        if len(batch) >= batch_size:
            flush()
    flush()
    return {"written": written, "duplicates_skipped": duplicates, "bad_messages_skipped": bad, "stopped_because": reason,
            "partitions_ended": sorted(ended), "files": writer.n_files}


# --- continuous mode: Kafka -> S3 Bronze (used by the news-consumer service on EC2) -----------------------
def batch_key(prefix: str, topic: str, partition: int, first: int, last: int, day: str) -> str:
    """Deterministic name from the offset range. Replaying the same offsets after a crash produces the
    same key, and the sink's put_if_absent turns the second write into a no-op."""
    return f"{prefix.rstrip('/')}/ingest_date={day}/part-{topic}-p{partition}-o{first:012d}-{last:012d}.jsonl"


def consume_to_sink(consumer, sink, prefix: str = "bronze/news_stream", max_batch: int = 500,
                    max_wait_s: float = 60.0, poll_timeout: float = 1.0, should_stop=lambda: False,
                    clock=time.monotonic, today=None, max_batches: int | None = None,
                    idle_stop_s: float | None = None, quarantine_prefix: str = "quarantine/news_stream",
                    compress: bool = False) -> dict:
    """Poll forever (or until should_stop / max_batches). A batch is flushed when it reaches max_batch
    messages or max_wait_s seconds. Flush = write one JSONL object per partition to the sink, THEN commit
    offsets synchronously. If a write fails the exception propagates and nothing is committed, so the
    restarted consumer reads the same messages again (at-least-once; Silver de-duplicates by event_id).
    Messages that are not valid JSON go to quarantine/ instead of blocking the partition.
    idle_stop_s: stop after this many seconds without a message (for one-shot runs and tests).
    The service on EC2 leaves it unset and runs until SIGTERM.
    compress: gzip each object and add .gz to its key (Spark and Athena read .jsonl.gz directly)."""
    import gzip
    from collections import OrderedDict
    from datetime import datetime, timezone
    today = today or (lambda: datetime.now(timezone.utc).date().isoformat())
    seen: OrderedDict[str, None] = OrderedDict()
    buf: dict[tuple[str, int], list] = {}
    stats = {"messages": 0, "written_events": 0, "duplicates_skipped": 0, "end_markers": 0, "bad_messages": 0,
             "batches": 0, "objects": [], "commits": 0}
    started = None          # time the first message of the current batch arrived
    last_msg = clock()

    def flush():
        nonlocal started
        if not buf:
            started = None
            return
        day = today()
        for (topic, part), rows in sorted(buf.items()):
            good = [r for r in rows if r[1] is not None]
            bad = [r for r in rows if r[1] is None]
            first, last = rows[0][0], rows[-1][0]
            if good:
                body = "".join(json.dumps(e, ensure_ascii=False) + "\n" for _, e, _ in good).encode()
                key = batch_key(prefix, topic, part, first, last, day)
                if compress:
                    body, key = gzip.compress(body, mtime=0), key + ".gz"
                outcome = sink.put_if_absent(key, body, "application/gzip" if compress else "application/x-ndjson")
                stats["objects"].append({"key": key, "events": len(good), "write": outcome})
                stats["written_events"] += len(good)
            if bad:
                body = "".join(json.dumps({"offset": o, "raw": raw}) + "\n" for o, _, raw in bad).encode()
                sink.put_if_absent(batch_key(quarantine_prefix, topic, part, first, last, day), body)
        consumer.commit(asynchronous=False)       # only after every object above is stored
        stats["commits"] += 1
        stats["batches"] += 1
        buf.clear()
        started = None

    while not should_stop():
        if max_batches is not None and stats["batches"] >= max_batches:
            break
        msg = consumer.poll(poll_timeout)
        if msg is not None:
            if msg.error():
                raise RuntimeError(f"Kafka error: {msg.error()}")
            stats["messages"] += 1
            last_msg = clock()
            if started is None:
                started = clock()
            raw = msg.value()
            try:
                event = json.loads(raw)
                if not isinstance(event, dict):
                    raise ValueError("not an object")
            except (ValueError, TypeError):
                stats["bad_messages"] += 1
                buf.setdefault((msg.topic(), msg.partition()), []).append(
                    (msg.offset(), None, raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)))
                continue
            if event.get("event_type") == END_MARKER:
                stats["end_markers"] += 1
                buf.setdefault((msg.topic(), msg.partition()), [])
            elif event.get("event_id") in seen:
                stats["duplicates_skipped"] += 1
            else:
                seen[event.get("event_id")] = None
                if len(seen) > 100_000:
                    seen.popitem(last=False)
                buf.setdefault((msg.topic(), msg.partition()), []).append((msg.offset(), event, None))
        elif idle_stop_s is not None and clock() - last_msg >= idle_stop_s:
            break
        pending = sum(len(v) for v in buf.values())
        if pending >= max_batch or (started is not None and clock() - started >= max_wait_s):
            # drop partitions that only held END markers before naming objects by offset range
            for k in [k for k, v in buf.items() if not v]:
                del buf[k]
            flush()
    for k in [k for k, v in buf.items() if not v]:
        del buf[k]
    flush()
    return stats
