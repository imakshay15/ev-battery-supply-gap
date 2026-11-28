"""Spark Structured Streaming job: news items in, classified disruption events out.

Structured Streaming treats a live source as an unbounded table and processes it in
small batches. Two sources are supported:
  files   a folder that receives JSONL files (used in tests and for the consumer output)
  kafka   a Kafka topic (needs the connector package on spark-submit, see docs/DEPLOYMENT.md)
Output is JSON Lines, which the MCP tools read from data/events/.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from evsg.news.classifier import RuleBasedClassifier

PAYLOAD = T.StructType([T.StructField("id", T.StringType()), T.StructField("published_at", T.StringType()),
                        T.StructField("title", T.StringType()), T.StructField("text", T.StringType()),
                        T.StructField("source", T.StringType())])
ENVELOPE = T.StructType([T.StructField("event_id", T.StringType()), T.StructField("event_type", T.StringType()),
                         T.StructField("payload", PAYLOAD)])
EVENT = T.StructType([T.StructField("event_type", T.StringType()), T.StructField("location", T.StringType()),
                      T.StructField("severity", T.StringType()), T.StructField("duration_days", T.IntegerType())])


def _classify(text):
    ev = RuleBasedClassifier().classify(text or "")
    return (ev.event_type, ev.location, ev.severity, ev.duration_days)


classify_udf = F.udf(_classify, EVENT)


def to_events(envelopes: DataFrame) -> DataFrame:
    """Envelope rows -> one row per detected disruption event. Items with no event are dropped."""
    df = envelopes.filter(F.col("event_type") == "news_item")
    df = df.withColumn("text_all", F.concat_ws(". ", F.col("payload.title"), F.col("payload.text")))
    df = df.withColumn("ev", classify_udf("text_all"))
    return (df.filter(F.col("ev.event_type").isNotNull())
              .select("event_id", F.col("payload.published_at").alias("published_at"),
                      F.col("payload.title").alias("headline"), F.col("ev.event_type").alias("event_type"),
                      F.col("ev.location").alias("location"), F.col("ev.severity").alias("severity"),
                      F.col("ev.duration_days").alias("duration_days")))


def read_source(spark: SparkSession, kind: str, location: str, topic: str | None = None) -> DataFrame:
    if kind == "files":
        return spark.readStream.schema(ENVELOPE).json(location)
    if kind == "kafka":
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", location)
               .option("subscribe", topic).option("startingOffsets", "earliest").load())
        return raw.select(F.from_json(F.col("value").cast("string"), ENVELOPE).alias("e")).select("e.*")
    raise ValueError("kind must be 'files' or 'kafka'")


def run_stream(spark: SparkSession, kind: str, location: str, out_dir: Path, checkpoint: Path,
               topic: str | None = None, once: bool = True):
    """once=True processes what is available and stops (batch-like). once=False keeps running."""
    events = to_events(read_source(spark, kind, location, topic))
    writer = (events.writeStream.format("json").option("path", str(out_dir)).option("checkpointLocation", str(checkpoint))
              .outputMode("append"))
    query = (writer.trigger(availableNow=True) if once else writer.trigger(processingTime="30 seconds")).start()
    query.awaitTermination()
    return query
