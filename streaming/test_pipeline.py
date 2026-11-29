"""Finite Kafka-to-report check. Run only against the disposable test broker."""

from datetime import datetime, timedelta
from contextlib import ExitStack
import json
import sys
from tempfile import TemporaryDirectory
import time
from uuid import UUID

from pyspark.sql import SparkSession

from bronze_ingest import to_bronze
from gold_report import read_report
from silver_ingest import start_event_silver_query
from window_metrics import _resolve_starting_version, start_window_metrics_query


TOPIC = "reservation.events.v1"
RESOURCE_A = str(UUID(int=1))
RESOURCE_B = str(UUID(int=2))
HOLD_ID = str(UUID(int=3))
CREATED = "RESERVATION_HOLD_CREATED"
REJECTED = "RESERVATION_REJECTED"
CONFIRMED = "RESERVATION_CONFIRMED"


def require_test_broker(broker):
    if broker != "nexa-verification-broker:9092":
        raise ValueError("Writer checks require the disposable nexa-verification-broker:9092")


def test_require_test_broker_rejects_other_brokers():
    require_test_broker("nexa-verification-broker:9092")
    for broker in ("redpanda:29092", "localhost:9092", "", None,
                   "nexa-verification-broker:9092,redpanda:29092"):
        try:
            require_test_broker(broker)
        except ValueError:
            pass
        else:
            raise AssertionError(f"Writer check accepted unsafe broker {broker!r}")


def test_pipeline(broker):
    require_test_broker(broker)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("nexa-pipeline-check")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    queries = []
    started = time.monotonic()
    base = datetime.utcnow().replace(second=0, microsecond=0)
    base = base.replace(minute=base.minute // 5 * 5) - timedelta(minutes=30)

    def publication(index, resource, event_type, occurred_at):
        payload = {"holdId": HOLD_ID}
        if event_type == CREATED:
            payload["expiresAt"] = (occurred_at + timedelta(minutes=15)).isoformat() + "Z"
        if event_type == REJECTED:
            payload = {"reason": "INSUFFICIENT_AVAILABILITY", "requestedUnits": 1,
                       "availableUnits": 0}
        return (resource, json.dumps({
            "eventId": str(UUID(int=1000 + index)), "eventVersion": 1,
            "eventType": event_type, "resourceId": resource,
            "holderRef": f"synthetic-holder-{index % 50}",
            "occurredAt": occurred_at.isoformat() + "Z", "payload": payload,
        }), index % 3)

    def publish(rows):
        (spark.createDataFrame(rows, "key string, value string, partition int")
         .write.format("kafka").option("kafka.bootstrap.servers", broker)
         .option("topic", TOPIC).save())

    try:
        with TemporaryDirectory(prefix="nexa-pipeline-") as root, ExitStack() as streams:
            bronze_path, silver_path = root + "/bronze", root + "/silver"
            quarantine_path, metrics_path = root + "/quarantine", root + "/windows"
            source = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", broker)
                      .option("subscribe", TOPIC).option("startingOffsets", "latest").load())

            def start_bronze():
                query = (to_bronze(source).writeStream.format("delta")
                         .option("checkpointLocation", root + "/checkpoint/bronze")
                         .start(bronze_path))
                queries.append(query)
                streams.callback(query.stop)
                return query

            def start_silver():
                query = start_event_silver_query(
                    spark, bronze_path, silver_path, quarantine_path,
                    root + "/checkpoint/silver")
                queries.append(query)
                streams.callback(query.stop)
                return query

            def start_metrics():
                query = start_window_metrics_query(
                    spark, silver_path, metrics_path, root + "/checkpoint/windows")
                queries.append(query)
                streams.callback(query.stop)
                return query

            bronze = start_bronze()
            bronze.processAllAvailable()
            publish([publication(501, RESOURCE_A, CONFIRMED, base - timedelta(minutes=10))])
            bronze.processAllAvailable()
            silver = start_silver()
            silver.processAllAvailable()
            _resolve_starting_version(spark, silver_path, root + "/checkpoint/windows")

            rows = [
                publication(index, RESOURCE_A if index < 250 else RESOURCE_B,
                            CREATED if index < 100 or 250 <= index < 450 else REJECTED,
                            base + timedelta(minutes=1))
                for index in range(500)
            ]
            duplicate_rows = rows[::50]
            conflicting = json.loads(rows[0][1])
            conflicting["holderRef"] = "conflicting-holder"
            publish(rows + duplicate_rows + [(RESOURCE_A, "invalid JSON", 0)])
            bronze.processAllAvailable()
            silver.processAllAvailable()
            # Submit the conflict in a later batch so the retained event must win.
            publish([(RESOURCE_A, json.dumps(conflicting), 1)])
            bronze.processAllAvailable()
            silver.processAllAvailable()
            metrics = start_metrics()
            metrics.processAllAvailable()
            assert read_report(spark, metrics_path).count() == 0

            for query in reversed(queries):
                query.stop()
            queries.clear()
            bronze, silver, metrics = start_bronze(), start_silver(), start_metrics()
            publish([publication(502, RESOURCE_A, CONFIRMED, base + timedelta(minutes=12))])
            bronze.processAllAvailable()
            silver.processAllAvailable()
            metrics.processAllAvailable()

            report_rows = read_report(spark, metrics_path).collect()
            assert len(report_rows) == 2
            assert all(row.window_start == base for row in report_rows)
            result = {row.resource_id: row for row in report_rows}
            assert set(result) == {RESOURCE_A, RESOURCE_B}
            assert (result[RESOURCE_A].attempt_count, result[RESOURCE_A].rejected_count) == (250, 150)
            assert result[RESOURCE_A].availability_pressure is True
            assert (result[RESOURCE_B].attempt_count, result[RESOURCE_B].rejected_count) == (250, 50)
            assert result[RESOURCE_B].availability_pressure is False
            bronze_rows = spark.read.format("delta").load(bronze_path)
            assert bronze_rows.count() == 514
            assert bronze_rows.select("partition").distinct().count() == 3
            assert spark.read.format("delta").load(silver_path).count() == 502
            assert spark.read.format("delta").load(quarantine_path).count() == 2
            # Repeating the drain must keep one finalized row per resource/window.
            bronze.processAllAvailable()
            silver.processAllAvailable()
            metrics.processAllAvailable()
            assert read_report(spark, metrics_path).count() == 2
            streams.close()
            print("NEXA_PIPELINE_TEST_OK " + json.dumps({
                "bronze_records": 514, "silver_events": 502, "quarantine_records": 2,
                "partitions": 3, "finalized_windows": 2,
                "elapsed_seconds": round(time.monotonic() - started, 3),
            }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    test_require_test_broker_rejects_other_brokers()
    test_pipeline(sys.argv[1])
