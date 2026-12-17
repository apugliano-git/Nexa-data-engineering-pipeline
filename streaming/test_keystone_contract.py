"""What Keystone's showcase/nexa_bridge.py reads, with good clocks and with one bad clock."""

from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from functools import lru_cache
import json
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import col

from bronze_ingest import to_bronze
from gold_report import read_report
import silver_ingest
from silver_ingest import SILVER_COLUMNS, _validation_schema, start_event_silver_query
from window_metrics import _resolve_starting_version, start_window_metrics_query


TOPIC = "reservation.events.v1"
RESOURCE, OTHER = str(UUID(int=1)), str(UUID(int=2))
HOLD = str(UUID(int=3))
NOW = datetime.now(timezone.utc).replace(tzinfo=None)
REPORT_SCHEMA = (
    "struct<window_start:timestamp,window_end:timestamp,resource_id:string,"
    "created_count:bigint,confirmed_count:bigint,released_count:bigint,expired_count:bigint,"
    "rejected_count:bigint,attempt_count:bigint,approx_distinct_holders:bigint,"
    "rule_id:string,min_attempts:int,min_rejection_rate:double,rejection_rate:double,"
    "availability_pressure:boolean>"
)


def spark_session():
    spark = SparkSession.builder.appName("nexa-keystone-contract").config(
        "spark.sql.session.timeZone", "UTC"
    ).config("spark.sql.shuffle.partitions", "2").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def publication(number, kind, occurred_at, resource=RESOURCE, sent_at=None):
    payload = {"holdId": HOLD}
    if kind == "HOLD_CREATED":
        payload["expiresAt"] = occurred_at.isoformat() + "Z"
    if kind == "EXPIRED":
        payload["scheduledExpiresAt"] = occurred_at.isoformat() + "Z"
    if kind == "REJECTED":
        payload = {"reason": "INSUFFICIENT_AVAILABILITY", "requestedUnits": 1, "availableUnits": 0}
    return Row(
        key=resource, topic=TOPIC, partition=0, offset=number, timestamp=sent_at or occurred_at,
        value=json.dumps({
            "eventId": str(UUID(int=1000 + number)), "eventType": "RESERVATION_" + kind,
            "eventVersion": 1, "occurredAt": occurred_at.isoformat() + "Z", "resourceId": resource,
            "holderRef": f"holder-{number % 4}", "payload": payload,
        }),
    )


@lru_cache
def observe(spark, bad_clock=()):
    """Run the bridge's sequence and return everything that it exports, plus quarantine."""
    now = NOW
    base = now.replace(minute=now.minute // 5 * 5, second=0, microsecond=0) - timedelta(minutes=30)
    in_window = base + timedelta(minutes=1)
    kinds = ["HOLD_CREATED"] * 10 + ["REJECTED"] * 12 + ["CONFIRMED", "RELEASED", "EXPIRED"]
    good = [publication(10 + i, kind, in_window) for i, kind in enumerate(kinds)]
    duplicate = good[0].asDict() | {"offset": 50}
    invalid = good[0].asDict() | {"offset": 51, "value": "invalid JSON"}
    schema = "key string, value string, topic string, partition int, offset long, timestamp timestamp"
    with TemporaryDirectory(prefix="nexa-contract-") as root, ExitStack() as streams:
        bronze, silver, quarantine, windows = [
            f"{root}/{name}" for name in ("bronze", "silver", "quarantine", "windows")]

        def publish(rows):
            rows = [tuple(dict(row.asDict() if isinstance(row, Row) else row)[name]
                          for name in ("key", "value", "topic", "partition", "offset", "timestamp"))
                    for row in rows]
            to_bronze(spark.createDataFrame(rows, schema)).write.format("delta").mode("append").save(bronze)

        publish([])
        (spark.createDataFrame([], _validation_schema()).select(*SILVER_COLUMNS)
         .write.format("delta").save(silver))
        boundary = _resolve_starting_version(spark, silver, root + "/checkpoint/windows")
        events = start_event_silver_query(spark, bronze, silver, quarantine, root + "/checkpoint/silver")
        streams.callback(events.stop)
        publish([publication(1, "CONFIRMED", base, OTHER)])
        events.processAllAvailable()
        metrics = start_window_metrics_query(spark, silver, windows, root + "/checkpoint/windows")
        streams.callback(metrics.stop)
        # The last event is four minutes ahead of this clock, inside the tolerance.
        for rows in (bad_clock, good + [duplicate, invalid],
                     [publication(60, "CONFIRMED", now + timedelta(minutes=4), OTHER, sent_at=now)]):
            if rows:
                publish(rows)
                events.processAllAvailable()
                metrics.processAllAvailable()
        mine = col("resourceId") == RESOURCE
        report = read_report(spark, windows).filter(col("resource_id") == RESOURCE)
        return {
            "base": base,
            "starting_version": boundary,
            "bronze_records": spark.read.format("delta").load(bronze).filter(col("key") == RESOURCE).count(),
            "accepted_events": sorted(
                tuple(row) for row in spark.read.format("delta").load(silver).filter(mine)
                .select("eventId", "eventType", "topic", "partition", "offset").collect()),
            "other_accepted": spark.read.format("delta").load(silver).filter(~mine).count(),
            "report_schema": report.schema.simpleString(),
            "rows": [row.asDict() for row in report.collect()],
            "quarantine": sorted(
                (row.offset, row.quarantine_reason)
                for row in spark.read.format("delta").load(quarantine).collect()),
        }, kinds


def test_good_clocks_change_nothing_that_keystone_reads():
    seen, kinds = observe(spark_session())
    base = seen["base"]
    assert seen["starting_version"] == 1
    assert seen["bronze_records"] == 27
    assert seen["accepted_events"] == sorted(
        (str(UUID(int=1010 + i)), "RESERVATION_" + kind, TOPIC, 0, 10 + i)
        for i, kind in enumerate(kinds))
    assert seen["other_accepted"] == 2
    assert seen["report_schema"] == REPORT_SCHEMA, seen["report_schema"]
    assert seen["rows"] == [{
        "window_start": base, "window_end": base + timedelta(minutes=5), "resource_id": RESOURCE,
        "created_count": 10, "confirmed_count": 1, "released_count": 1, "expired_count": 1,
        "rejected_count": 12, "attempt_count": 22, "approx_distinct_holders": 4,
        "rule_id": "availability_pressure_v1", "min_attempts": 20, "min_rejection_rate": 0.5,
        "rejection_rate": 12 / 22, "availability_pressure": True,
    }], seen["rows"]
    assert seen["quarantine"] == [(51, "invalid_json")]


def test_one_bad_clock_does_not_erase_the_metrics_of_others():
    spark = spark_session()
    expected = dict(observe(spark)[0])
    # A wrong producer clock sets both the event time and Kafka's timestamp.
    seen = dict(observe(spark, (publication(5, "CONFIRMED", datetime(2099, 1, 1), OTHER),))[0])
    assert seen.pop("quarantine") == [(5, "occurred_at_in_future"), *expected.pop("quarantine")]
    assert seen == expected


def test_real_clock_tolerance_is_exactly_five_minutes():
    spark = spark_session()
    now = datetime(2026, 9, 20, 12, 0, tzinfo=timezone.utc)
    limit = datetime(2026, 9, 20, 12, 5)
    rows = [publication(1, "CONFIRMED", limit),
            publication(2, "CONFIRMED", limit + timedelta(microseconds=1))]
    with TemporaryDirectory(prefix="nexa-tolerance-") as root, patch.object(
        silver_ingest, "_utc_now", return_value=now
    ):
        silver_ingest.process_batch(spark.createDataFrame(rows), 0, root + "/silver", root + "/quarantine")
        accepted = spark.read.format("delta").load(root + "/silver").collect()
        rejected = spark.read.format("delta").load(root + "/quarantine").collect()
    assert [row.offset for row in accepted] == [1]
    assert [(row.offset, row.eventId, row.quarantine_reason) for row in rejected] == [
        (2, str(UUID(int=1002)), "occurred_at_in_future")]


if __name__ == "__main__":
    test_good_clocks_change_nothing_that_keystone_reads()
    print("KEYSTONE_CONTRACT_GOOD_CLOCKS_OK", flush=True)
    test_one_bad_clock_does_not_erase_the_metrics_of_others()
    test_real_clock_tolerance_is_exactly_five_minutes()
    spark_session().stop()
    print("NEXA_KEYSTONE_CONTRACT_OK")
