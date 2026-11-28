"""Command-line entry points for the Kafka path.

  python -m evsg.streaming.cli produce  --file data/samples/news_SYNTHETIC_demo.jsonl
  python -m evsg.streaming.cli consume  --out data/events/raw
  python -m evsg.streaming.cli upload   --dir data/events/raw --bucket $LAKE_BUCKET

These wire the real clients (confluent-kafka, boto3) into the tested logic. The logic is
unit-tested with fakes; running against a real broker needs Docker (see docs/DEPLOYMENT.md).
"""
from __future__ import annotations

import argparse
import os
import uuid
from pathlib import Path

from evsg.streaming.consumer import BatchWriter, consume_until_complete
from evsg.streaming.producer import publish_jsonl
from evsg.streaming.s3_upload import upload_dir

BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "news.events")
PARTITIONS = int(os.environ.get("KAFKA_PARTITIONS", "3"))


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("produce")
    p.add_argument("--file", required=True)
    p.add_argument("--source", default="file")
    c = sub.add_parser("consume")
    c.add_argument("--out", required=True)
    c.add_argument("--group", default="evsg-consumer")
    u = sub.add_parser("upload")
    u.add_argument("--dir", required=True)
    u.add_argument("--bucket", required=True)
    u.add_argument("--prefix", default="bronze/news")
    args = parser.parse_args()

    if args.cmd == "produce":
        from confluent_kafka import Producer
        print(publish_jsonl(Producer({"bootstrap.servers": BROKER, "acks": "all"}), TOPIC, Path(args.file),
                            args.source, uuid.uuid4().hex[:8], PARTITIONS))
    elif args.cmd == "consume":
        from confluent_kafka import Consumer
        consumer = Consumer({"bootstrap.servers": BROKER, "group.id": args.group, "auto.offset.reset": "earliest",
                             "enable.auto.commit": False})
        consumer.subscribe([TOPIC])
        try:
            print(consume_until_complete(consumer, BatchWriter(Path(args.out)), PARTITIONS))
        finally:
            consumer.close()
    else:
        import boto3  # credentials come from the instance role or your AWS profile
        print(upload_dir(boto3.client("s3"), args.bucket, args.prefix, Path(args.dir)))


if __name__ == "__main__":
    main()
