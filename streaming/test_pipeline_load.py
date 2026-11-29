"""Two-minute, fixed-rate check against a fresh disposable three-partition broker."""

from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from uuid import UUID

from pyspark.sql import SparkSession

from bronze_ingest import to_bronze
from gold_report import read_report
from silver_ingest import start_event_silver_query
from test_pipeline import require_test_broker
from window_metrics import _resolve_starting_version, start_window_metrics_query


TOPIC = "reservation.events.v1"
RATE = 10
DURATION_SECONDS = 120
PUBLICATIONS = RATE * DURATION_SECONDS
CREATED = "RESERVATION_HOLD_CREATED"
REJECTED = "RESERVATION_REJECTED"


def test_pipeline_load(broker):
    require_test_broker(broker)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("nexa-fixed-rate-check")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    base = datetime.utcnow().replace(second=0, microsecond=0)
    base = base.replace(minute=base.minute // 5 * 5) - timedelta(minutes=30)

    def publication(index, occurred_at):
        resource_id = str(UUID(int=1 + index % 20))
        event_type = CREATED if index // 20 % 2 == 0 else REJECTED
        payload = {"holdId": str(UUID(int=100)),
                   "expiresAt": (occurred_at + timedelta(minutes=15)).isoformat() + "Z"}
        if event_type == REJECTED:
            payload = {"reason": "INSUFFICIENT_AVAILABILITY", "requestedUnits": 1,
                       "availableUnits": 0}
        return resource_id, json.dumps({
            "eventId": str(UUID(int=1000 + index)), "eventVersion": 1,
            "eventType": event_type, "resourceId": resource_id,
            "holderRef": f"synthetic-holder-{index % 50}",
            "occurredAt": occurred_at.isoformat() + "Z", "payload": payload,
        }), event_type

    try:
        with TemporaryDirectory(prefix="nexa-load-") as root, ExitStack() as streams:
            bronze_path, silver_path = root + "/bronze", root + "/silver"
            quarantine_path, metrics_path = root + "/quarantine", root + "/windows"
            properties = spark._jvm.java.util.Properties()
            for key, value in {
                "bootstrap.servers": broker,
                "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer": "org.apache.kafka.common.serialization.StringSerializer",
                "delivery.timeout.ms": "30000", "request.timeout.ms": "10000",
                "max.block.ms": "10000",
            }.items():
                properties.setProperty(key, value)
            producer = spark._jvm.org.apache.kafka.clients.producer.KafkaProducer(properties)
            streams.callback(producer.close)

            def publish(record):
                key, value, _ = record
                message = spark._jvm.org.apache.kafka.clients.producer.ProducerRecord(
                    TOPIC, key, value)
                producer.send(message).get()

            source = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", broker)
                      .option("subscribe", TOPIC).option("startingOffsets", "latest").load())
            bronze = (to_bronze(source).writeStream.format("delta")
                      .option("checkpointLocation", root + "/checkpoint/bronze")
                      .start(bronze_path))
            streams.callback(bronze.stop)
            bronze.processAllAvailable()
            publish(publication(5000, base - timedelta(minutes=10)))
            bronze.processAllAvailable()
            initial_offsets = bronze.lastProgress["sources"][0]["endOffset"]
            initial_offset_total = sum(initial_offsets[TOPIC].values())
            silver = start_event_silver_query(
                spark, bronze_path, silver_path, quarantine_path, root + "/checkpoint/silver")
            streams.callback(silver.stop)
            silver.processAllAvailable()
            checkpoint = root + "/checkpoint/windows"
            _resolve_starting_version(spark, silver_path, checkpoint)
            # An empty metadata commit lets H5 start before controlled traffic begins.
            spark.sql(f"ALTER TABLE delta.`{silver_path}` SET TBLPROPERTIES ('nexa.load' = 'true')")
            metrics = start_window_metrics_query(spark, silver_path, metrics_path, checkpoint)
            streams.callback(metrics.stop)
            metrics.processAllAvailable()

            counts = Counter()
            duplicates = invalid = unique = 0
            last_record = None
            lag_samples = []
            started = time.monotonic()
            print("NEXA_LOAD_STARTED rate=10 publications_per_second duration_seconds=120", flush=True)
            for index in range(PUBLICATIONS):
                time.sleep(max(0, started + index / RATE - time.monotonic()))
                if index % 101 == 100:
                    record = (str(UUID(int=1)), "invalid JSON", None)
                    invalid += 1
                elif index % 11 == 10:
                    record = last_record
                    duplicates += 1
                else:
                    record = publication(index, base + timedelta(minutes=1))
                    last_record = record
                    counts[(record[0], record[2])] += 1
                    unique += 1
                publish(record)
                if index % 100 == 99:
                    progress = bronze.lastProgress
                    offsets = progress["sources"][0].get("endOffset") if progress else None
                    if offsets:
                        consumed = sum(offsets[TOPIC].values()) - initial_offset_total
                        lag_samples.append(index + 1 - consumed)
            time.sleep(max(0, started + DURATION_SECONDS - time.monotonic()))
            publish_seconds = time.monotonic() - started
            assert publish_seconds <= DURATION_SECONDS * 1.1, "Publisher missed its target rate"

            drain_started = time.monotonic()
            bronze.processAllAvailable()
            silver.processAllAvailable()
            metrics.processAllAvailable()
            drain_seconds = time.monotonic() - drain_started
            assert drain_seconds <= 180, "Pipeline exceeded the three-minute drain budget"
            bronze_rows = spark.read.format("delta").load(bronze_path)
            assert bronze_rows.count() == PUBLICATIONS + 1
            assert bronze_rows.select("partition").distinct().count() == 3
            assert spark.read.format("delta").load(silver_path).count() == unique + 1
            assert spark.read.format("delta").load(quarantine_path).count() == invalid

            publish(publication(5001, base + timedelta(minutes=12)))
            bronze.processAllAvailable()
            silver.processAllAvailable()
            metrics.processAllAvailable()
            resources = {resource for resource, _ in counts}
            report_rows = read_report(spark, metrics_path).collect()
            assert len(report_rows) == len(resources)
            assert all(row.window_start == base for row in report_rows)
            result = {row.resource_id: row for row in report_rows}
            assert set(result) == resources
            for resource, row in result.items():
                created = counts[(resource, CREATED)]
                rejected = counts[(resource, REJECTED)]
                assert (row.created_count, row.rejected_count) == (created, rejected)
                assert row.attempt_count == created + rejected
                assert row.availability_pressure == (
                    created + rejected >= 20 and 2 * rejected >= created + rejected)
            assert spark.read.format("delta").load(bronze_path).count() == PUBLICATIONS + 2
            assert spark.read.format("delta").load(silver_path).count() == unique + 2
            streams.close()
            peak_path = Path("/sys/fs/cgroup/memory.peak")
            memory_peak_bytes = int(peak_path.read_text()) if peak_path.exists() else None
            print("NEXA_LOAD_TEST_OK " + json.dumps({
                "publications": PUBLICATIONS, "unique_load_events": unique,
                "duplicate_publications": duplicates, "invalid_publications": invalid,
                "publish_seconds": round(publish_seconds, 3),
                "publications_per_second": round(PUBLICATIONS / publish_seconds, 3),
                "drain_seconds": round(drain_seconds, 3),
                "sampled_bronze_lag_max_records": max(lag_samples, default=0),
                "finalized_windows": len(result), "memory_peak_bytes": memory_peak_bytes,
            }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    test_pipeline_load(sys.argv[1])
