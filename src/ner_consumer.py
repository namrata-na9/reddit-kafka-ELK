"""Spark Structured Streaming job: Kafka (comments) -> spaCy NER -> Kafka (entity counts).

Reads JSON comment events produced by `producer.py`, extracts named entities with
a Python UDF (spaCy loaded once per worker), keeps a running count per
(subreddit, entity label, entity) and publishes every updated count to the
entities topic, where Logstash picks it up and upserts it into Elasticsearch.

Run:
  python src/ner_consumer.py                 # write counts to Kafka (default)
  python src/ner_consumer.py --sink console  # print counts for debugging
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType

from config import KafkaConfig, SparkConfig

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
SEP = "␟"  # must match nlp._SEP

COMMENT_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("subreddit", StringType()),
    StructField("post_id", StringType()),
    StructField("post_title", StringType()),
    StructField("author", StringType()),
    StructField("body", StringType()),
    StructField("score", LongType()),
    StructField("created_utc", LongType()),
    StructField("permalink", StringType()),
])


def build_spark() -> SparkSession:
    # Make Spark's Python workers use this same interpreter (the project venv);
    # otherwise they pick up whatever `python3` is first on PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("RedditNamedEntityCount")
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "4")  # default 200 is overkill locally
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # Ship the NLP helper module to the Python workers.
    spark.sparkContext.addPyFile(str(Path(__file__).with_name("nlp.py")))
    return spark


def make_ner_udf(model: str, labels: list[str]):
    label_set = frozenset(labels)

    # A plain (pickle-based) Python UDF rather than a pandas/Arrow UDF: Arrow in
    # Spark 3.5 does not run on Java 18+, and the expensive part - loading the
    # spaCy model - is already cached once per worker in nlp.get_nlp().
    @udf(ArrayType(StringType()))
    def ner(text: str) -> list[str]:
        from nlp import extract_entities  # imported on the worker

        return extract_entities([text or ""], model, label_set)[0]

    return ner


def build_query(spark: SparkSession, kafka: KafkaConfig, cfg: SparkConfig, sink: str):
    comments = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("subscribe", kafka.comments_topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 2000)  # back-pressure: bounded micro-batches
        .load()
        .select(F.from_json(F.col("value").cast("string"), COMMENT_SCHEMA).alias("c"))
        .select("c.*")
        .where(F.col("body").isNotNull())
    )

    ner = make_ner_udf(cfg.spacy_model, cfg.entity_labels)

    entities = (
        comments.select("subreddit", F.explode(ner(F.col("body"))).alias("pair"))
        .select(
            "subreddit",
            F.split("pair", SEP).getItem(0).alias("label"),
            F.split("pair", SEP).getItem(1).alias("entity"),
        )
        .withColumn("entity_key", F.lower("entity"))
    )

    counts = entities.groupBy("subreddit", "label", "entity_key").agg(
        F.count("*").alias("count"),
        F.first("entity").alias("entity"),  # keep a human-readable casing
    )

    trigger = {"processingTime": f"{cfg.trigger_seconds} seconds"}

    if sink == "console":
        return (
            counts.writeStream.outputMode("update")
            .format("console")
            .option("truncate", "false")
            .option("numRows", 30)
            .trigger(**trigger)
            .start()
        )

    out = counts.select(
        F.concat_ws("|", "subreddit", "label", "entity_key").alias("key"),
        F.to_json(
            F.struct(
                F.concat_ws("|", "subreddit", "label", "entity_key").alias("doc_id"),
                "subreddit",
                "label",
                "entity",
                "entity_key",
                "count",
            )
        ).alias("value"),
    )
    return (
        out.writeStream.outputMode("update")
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("topic", kafka.entities_topic)
        .option("checkpointLocation", cfg.checkpoint_dir)
        .trigger(**trigger)
        .start()
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Named-entity counting over Reddit comments.")
    parser.add_argument("--sink", choices=["kafka", "console"], default="kafka")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    kafka_cfg, spark_cfg = KafkaConfig(), SparkConfig()
    spark = build_spark()
    query = build_query(spark, kafka_cfg, spark_cfg, args.sink)
    logging.info(
        "Streaming '%s' -> NER -> %s. Spark UI: http://localhost:4040",
        kafka_cfg.comments_topic,
        f"topic '{kafka_cfg.entities_topic}'" if args.sink == "kafka" else "console",
    )
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
