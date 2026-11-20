"""Read an isolated Ratchet demo topic, then close its windows with a test clock.

The clock record goes only to temporary Silver. HTTP payloads and Kafka metadata
are consumed unchanged. Never point this check at a personal/shared broker.
"""

from datetime import timedelta
from contextlib import ExitStack
import json
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import Row, SparkSession

from bronze_ingest import to_bronze
from gold_report import read_report
from silver_ingest import (
    SILVER_COLUMNS, SUPPORTED_EVENT_TYPES, _validation_schema, process_batch,
    start_event_silver_query,
)
from window_metrics import (
    _resolve_starting_version, aggregate_window_metrics, start_window_metrics_query,
)


def test_ratchet_pipeline(broker):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("nexa-ratchet-pipeline-check")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="nexa-ratchet-") as root, ExitStack() as streams:
            bronze_path, silver_path = root + "/bronze", root + "/silver"
            quarantine_path, metrics_path = root + "/quarantine", root + "/windows"
            checkpoint_path = root + "/checkpoint/windows"
            (spark.createDataFrame([], _validation_schema()).select(*SILVER_COLUMNS)
             .write.format("delta").save(silver_path))
            _resolve_starting_version(spark, silver_path, checkpoint_path)
            kafka = (spark.readStream.format("kafka")
                     .option("kafka.bootstrap.servers", broker)
                     .option("subscribe", "reservation.events.v1")
                     .option("startingOffsets", "earliest").load())
            bronze = (to_bronze(kafka).writeStream.format("delta")
                      .option("checkpointLocation", root + "/checkpoint/bronze")
                      .trigger(availableNow=True).start(bronze_path))
            streams.callback(bronze.stop)
            assert bronze.awaitTermination(120), "Ratchet source did not finish"
            silver = start_event_silver_query(
                spark, bronze_path, silver_path, quarantine_path,
                root + "/checkpoint/silver")
            streams.callback(silver.stop)
            silver.processAllAvailable()
            accepted = spark.read.format("delta").load(silver_path)
            accepted_count = accepted.count()
            assert accepted_count > 0
            types = {row.eventType for row in accepted.select("eventType").distinct().collect()}
            assert types <= set(SUPPORTED_EVENT_TYPES)
            assert {"RESERVATION_HOLD_CREATED", "RESERVATION_REJECTED",
                    "RESERVATION_CONFIRMED", "RESERVATION_EXPIRED"} <= types
            raw_count = spark.read.format("delta").load(bronze_path).count()
            assert raw_count >= accepted_count
            assert not DeltaTable.isDeltaTable(spark, quarantine_path)
            expected = aggregate_window_metrics(accepted, with_watermark=False)
            expected_rows = set(expected.toJSON().collect())
            latest_end = expected.agg({"window_end": "max"}).first()[0]
            metrics = start_window_metrics_query(spark, silver_path, metrics_path, checkpoint_path)
            streams.callback(metrics.stop)
            metrics.processAllAvailable()

            # Advance event time deterministically without changing HTTP event timestamps.
            clock = latest_end + timedelta(minutes=6)
            resource_id = str(uuid4())
            payload = json.dumps({
                "eventId": str(uuid4()), "eventVersion": 1,
                "eventType": "RESERVATION_CONFIRMED", "resourceId": resource_id,
                "holderRef": "nexa-test-clock", "occurredAt": clock.isoformat() + "Z",
                "payload": {"holdId": str(uuid4())},
            })
            clock_record = spark.createDataFrame([Row(
                key=resource_id, value=payload, topic="nexa.test.clock",
                partition=0, offset=0, timestamp=clock,
            )])
            process_batch(clock_record, 0, silver_path, quarantine_path)
            metrics.processAllAvailable()
            actual = spark.read.format("delta").load(metrics_path)
            assert set(actual.select(*expected.columns).toJSON().collect()) == expected_rows
            report = read_report(spark, metrics_path)
            for row in report.collect():
                assert row.availability_pressure == (
                    row.attempt_count >= 20 and 2 * row.rejected_count >= row.attempt_count)
            window_count = report.count()
            streams.close()
            print("NEXA_RATCHET_PIPELINE_TEST_OK " + json.dumps({
                "bronze_records": raw_count, "accepted_http_events": accepted_count,
                "event_types": sorted(types), "finalized_windows": window_count,
                "window_closure": "synthetic clock in temporary Silver",
            }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    test_ratchet_pipeline(sys.argv[1])
