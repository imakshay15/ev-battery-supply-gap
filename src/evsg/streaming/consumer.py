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
    written = duplicates = 0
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
        event = json.loads(msg.value())
        if event.get("event_type") == END_MARKER:
            ended.add(msg.partition())
            if len(ended) >= expected_partitions:
                reason = "all_partitions_ended"
                break
            continue
        if event["event_id"] in seen_ids:
            duplicates += 1
            continue
        seen_ids.add(event["event_id"])
        batch.append(event)
        if len(batch) >= batch_size:
            flush()
    flush()
    return {"written": written, "duplicates_skipped": duplicates, "stopped_because": reason,
            "partitions_ended": sorted(ended), "files": writer.n_files}
