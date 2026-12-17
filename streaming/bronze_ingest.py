import hashlib
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, expr, max as spark_max


BROKER = os.environ.get("NEXA_KAFKA_BROKER", "redpanda:29092")
TOPIC = "reservation.events.v1"
BRONZE_PATH = "/opt/nexa/data/bronze"
CHECKPOINT_PATH = "/opt/nexa/data/checkpoint/bronze"
# Used only with a new checkpoint. An existing checkpoint continues where it stopped.
STARTING_OFFSETS = os.environ.get("NEXA_STARTING_OFFSETS", "latest")

logger = logging.getLogger("nexa.bronze")


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    return kafka_df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
        col("topic").cast("string").alias("topic"),
        col("partition").cast("int").alias("partition"),
        col("offset").cast("long").alias("offset"),
        col("timestamp").cast("timestamp").alias("timestamp"),
    )


def _read_record(consumer, partition, offset):
    """Return the first record at or after the offset."""
    consumer.assign([partition])
    consumer.seek(partition, offset)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        for record in consumer.poll(1000).records(partition):
            return record
    raise TimeoutError(f"Kafka did not return the record at {partition.toString()} offset {offset}")


def assert_topic_continues(
    spark: SparkSession, broker: str, topic: str, bronze_path: str
) -> None:
    """Stop if the topic was recreated, because its offsets now name other events.

    Resuming would skip the new events below the saved offset without an error. With
    fewer new events, Spark would save an impossible offset range and never recover.
    """
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, bronze_path):
        return
    saved = spark.read.format("delta").load(bronze_path).where(col("topic") == topic)
    last_offsets = {
        row["partition"]: row["last_offset"]
        for row in saved.groupBy("partition")
        .agg(spark_max("offset").alias("last_offset")).collect()
    }
    if not last_offsets:
        return

    kafka = spark._jvm.org.apache.kafka
    properties = spark._jvm.java.util.Properties()
    deserializer = "org.apache.kafka.common.serialization.ByteArrayDeserializer"
    for name, value in {
        "bootstrap.servers": broker,
        "key.deserializer": deserializer,
        "value.deserializer": deserializer,
        "allow.auto.create.topics": "false",
        "max.poll.records": "1",
    }.items():
        properties.setProperty(name, value)
    consumer = kafka.clients.consumer.KafkaConsumer(properties)
    try:
        available = {info.partition() for info in consumer.partitionsFor(topic) or ()}
        for number, offset in sorted(last_offsets.items()):
            unchanged = False
            if number in available:
                partition = kafka.common.TopicPartition(topic, number)
                if offset < consumer.beginningOffsets([partition])[partition]:
                    logger.warning(
                        "Cannot compare %s-%s offset %s: Kafka's retention removed it",
                        topic, number, offset,
                    )
                    continue
                if offset < consumer.endOffsets([partition])[partition]:
                    record = _read_record(consumer, partition, offset)
                    if record.offset() != offset:
                        continue  # Compaction removed the saved record.
                    value = record.value()
                    expected = (
                        saved.where((col("partition") == number) & (col("offset") == offset))
                        .select(
                            expr("unix_millis(timestamp)"),
                            expr("sha2(cast(value AS BINARY), 256)"),
                        ).first()
                    )
                    unchanged = tuple(expected) == (
                        record.timestamp(),
                        None if value is None else hashlib.sha256(value).hexdigest(),
                    )
            if not unchanged:
                raise RuntimeError(
                    f"Kafka topic {topic} was recreated: partition {number} offset {offset} "
                    "no longer holds the event saved in Bronze. Nothing was skipped. Follow "
                    "'Recover from a recreated topic' in docs/running-nexa.md"
                )
    finally:
        consumer.close()


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("nexa-bronze-ingest")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.warning(
            "Starting Bronze ingestion topic=%s broker=%s bronze=%s checkpoint=%s",
            TOPIC,
            BROKER,
            BRONZE_PATH,
            CHECKPOINT_PATH,
        )

        assert_topic_continues(spark, BROKER, TOPIC, BRONZE_PATH)

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", BROKER)
            .option("subscribe", TOPIC)
            .option("startingOffsets", STARTING_OFFSETS)
            .load()
        )

        query = (
            to_bronze(kafka_df)
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", CHECKPOINT_PATH)
            .start(BRONZE_PATH)
        )
        while query.lastProgress is None:
            if query.awaitTermination(1):
                return
        logger.info("NEXA_BRONZE_SOURCE_READY checkpoint=%s", CHECKPOINT_PATH)
        query.awaitTermination()
    except Exception:
        logger.exception("Bronze ingestion stopped with an error")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    main()
