"""Command-line entry points for the Kafka path.

  python -m evsg.streaming.cli create-topic                       # topic with partitions and retention
  python -m evsg.streaming.cli produce  --file data/samples/news_SYNTHETIC_demo.jsonl --source demo
  python -m evsg.streaming.cli poll-gdelt --interval 900           # continuous: GDELT -> Kafka
  python -m evsg.streaming.cli consume-s3 --bucket $LAKE_BUCKET    # continuous: Kafka -> S3 bronze/news_stream
  python -m evsg.streaming.cli consume  --out data/events/raw       # one-off batch until END markers
  python -m evsg.streaming.cli upload   --dir data/events/raw --bucket $LAKE_BUCKET

One broker and replication factor 1: this is a development/portfolio setup. If the broker's disk is
lost, unconsumed events are lost. A production setup needs 3+ brokers and replication factor 3.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import uuid
from pathlib import Path

from evsg.streaming.consumer import BatchWriter, consume_to_sink, consume_until_complete
from evsg.streaming.producer import publish_jsonl
from evsg.streaming.s3_upload import upload_dir

BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "news.events")
PARTITIONS = int(os.environ.get("KAFKA_PARTITIONS", "3"))
RETENTION_MS = int(os.environ.get("KAFKA_RETENTION_MS", str(7 * 24 * 3600 * 1000)))


def topic_partitions(client, topic: str, default: int) -> int:
    """Partition count from the broker's metadata (falls back to `default` if the topic does not exist yet)."""
    md = client.list_topics(topic, timeout=10)
    t = md.topics.get(topic)
    return len(t.partitions) if t is not None and t.error is None and t.partitions else default


def create_topic(admin, topic: str, partitions: int, retention_ms: int) -> str:
    from confluent_kafka.admin import NewTopic
    if topic in admin.list_topics(timeout=10).topics:
        return "exists"
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1,
                                        config={"retention.ms": str(retention_ms), "cleanup.policy": "delete"})])[topic]
    fut.result(timeout=30)
    return "created"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("create-topic")
    p = sub.add_parser("produce")
    p.add_argument("--file", required=True)
    p.add_argument("--source", default="file")
    g = sub.add_parser("poll-gdelt")
    g.add_argument("--interval", type=int, default=900)
    c = sub.add_parser("consume")
    c.add_argument("--out", required=True)
    c.add_argument("--group", default="evsg-consumer")
    s = sub.add_parser("consume-s3")
    s.add_argument("--bucket", default=os.environ.get("LAKE_BUCKET"))
    s.add_argument("--local-dir", help="write to a local folder laid out like the bucket instead of S3")
    s.add_argument("--group", default="evsg-news-to-s3")
    s.add_argument("--max-batch", type=int, default=500)
    s.add_argument("--max-wait", type=float, default=60.0)
    u = sub.add_parser("upload")
    u.add_argument("--dir", required=True)
    u.add_argument("--bucket", required=True)
    u.add_argument("--prefix", default="bronze/news")
    args = parser.parse_args()

    if args.cmd == "create-topic":
        from confluent_kafka.admin import AdminClient
        print(create_topic(AdminClient({"bootstrap.servers": BROKER}), TOPIC, PARTITIONS, RETENTION_MS))
    elif args.cmd == "produce":
        from confluent_kafka import Producer
        prod = Producer({"bootstrap.servers": BROKER, "acks": "all", "enable.idempotence": True})
        print(publish_jsonl(prod, TOPIC, Path(args.file), args.source, uuid.uuid4().hex[:8],
                            topic_partitions(prod, TOPIC, PARTITIONS)))
    elif args.cmd == "poll-gdelt":
        from confluent_kafka import Producer
        from evsg.streaming.gdelt_poller import run_forever
        run_forever(Producer({"bootstrap.servers": BROKER, "acks": "all", "enable.idempotence": True}), TOPIC, args.interval)
    elif args.cmd == "consume":
        from confluent_kafka import Consumer
        consumer = Consumer({"bootstrap.servers": BROKER, "group.id": args.group, "auto.offset.reset": "earliest",
                             "enable.auto.commit": False})
        consumer.subscribe([TOPIC])
        try:
            print(consume_until_complete(consumer, BatchWriter(Path(args.out)), topic_partitions(consumer, TOPIC, PARTITIONS)))
        finally:
            consumer.close()
    elif args.cmd == "consume-s3":
        from confluent_kafka import Consumer
        from evsg.sources.sink import LocalSink, S3Sink
        sink = LocalSink(Path(args.local_dir)) if args.local_dir else S3Sink(args.bucket)
        consumer = Consumer({"bootstrap.servers": BROKER, "group.id": args.group, "auto.offset.reset": "earliest",
                             "enable.auto.commit": False, "enable.auto.offset.store": True})
        consumer.subscribe([TOPIC])
        stop = {"flag": False}
        signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))   # docker stop -> flush, commit, exit
        try:
            stats = consume_to_sink(consumer, sink, max_batch=args.max_batch, max_wait_s=args.max_wait,
                                    should_stop=lambda: stop["flag"])
            print(json.dumps({k: v for k, v in stats.items() if k != "objects"}))
        finally:
            consumer.close()
    else:
        import boto3  # credentials come from the instance role or your AWS profile
        print(upload_dir(boto3.client("s3"), args.bucket, args.prefix, Path(args.dir)))


if __name__ == "__main__":
    main()
