from datetime import datetime, timedelta
import json
import os
from threading import Event, Thread
from tempfile import TemporaryDirectory
import sys
from unittest.mock import patch

from pyspark.sql import Row, SparkSession
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from silver_ingest import process_batch
import window_metrics
from window_metrics import start_window_metrics_query


CREATED = "RESERVATION_HOLD_CREATED"
CONFIRMED = "RESERVATION_CONFIRMED"
RELEASED = "RESERVATION_RELEASED"
EXPIRED = "RESERVATION_EXPIRED"
REJECTED = "RESERVATION_REJECTED"
RESOURCE_ID = "11111111-1111-4111-8111-111111111111"
HOLD_ID = "22222222-2222-4222-8222-222222222222"
EVENT_IDS = [
    "33333333-3333-4333-8333-333333333333",
    "44444444-4444-4444-8444-444444444444",
    "55555555-5555-4555-8555-555555555555",
    "66666666-6666-4666-8666-666666666666",
    "77777777-7777-4777-8777-777777777777",
    "88888888-8888-4888-8888-888888888888",
]
BRONZE_SCHEMA = StructType(
    [
        StructField("key", StringType()),
        StructField("value", StringType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("timestamp", TimestampType()),
    ]
)
METRICS_SCHEMA = StructType(
    [
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("resource_id", StringType()),
        StructField("created_count", LongType()),
        StructField("confirmed_count", LongType()),
        StructField("released_count", LongType()),
        StructField("expired_count", LongType()),
        StructField("rejected_count", LongType()),
        StructField("attempt_count", LongType()),
        StructField("approx_distinct_holders", LongType()),
    ]
)


def spark_session():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("nexa-window-metrics-stream-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def event(event_type, occurred_at, resource_id="resource-a", holder_ref="holder-1"):
    return Row(
        eventType=event_type,
        occurredAt=occurred_at,
        resourceId=resource_id,
        holderRef=holder_ref,
    )


def append_events(spark, path, rows, mode="append"):
    spark.createDataFrame(rows).write.format("delta").mode(mode).save(path)


def append_metadata_commit(spark, path, value="boundary"):
    spark.sql(
        f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES "
        f"('nexa.test.boundary' = '{value}')"
    )


def initialize_metrics_table(spark, path):
    spark.createDataFrame([], METRICS_SCHEMA).write.format("delta").save(path)


def start_query(spark, silver_path, metrics_path, checkpoint_path):
    return start_window_metrics_query(spark, silver_path, metrics_path, checkpoint_path)


def read_metrics(spark, path):
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        return []
    return (
        spark.read.format("delta")
        .load(path)
        .orderBy("window_start", "resource_id")
        .collect()
    )


def new_time(minute, second=0):
    return datetime(2026, 9, 15, 10, minute, second)


def first_window(spark, path):
    return [
        row for row in read_metrics(spark, path)
        if row.resource_id == "resource-a"
        and row.window_start == datetime(2026, 9, 15, 10, 0)
    ]


def progress_rows(query):
    return query.recentProgress


def test_latest_start_skips_existing_commits_and_quiet_open_window_is_not_written():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            # Commit order is deliberately opposite to event-time order.
            append_events(
                spark,
                silver_path,
                [event(CREATED, new_time(4), holder_ref="history-newer")],
                "overwrite",
            )
            append_events(
                spark,
                silver_path,
                [event(CREATED, new_time(1), holder_ref="history-older")],
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)

            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                append_events(
                    spark,
                    silver_path,
                    [event(CREATED, new_time(2), holder_ref="live-holder")],
                )
                query.processAllAvailable()
                assert query.exception() is None
                assert read_metrics(spark, metrics_path) == []
                assert (
                    sum(progress["numInputRows"] for progress in progress_rows(query))
                    == 1
                )
                current = query.lastProgress
                assert current["stateOperators"]
                assert sum(
                    state["numRowsTotal"] for state in current["stateOperators"]
                ) >= 1

                # With no newer event-time data, the open window remains in state.
                query.processAllAvailable()
                assert read_metrics(spark, metrics_path) == []

                append_events(
                    spark,
                    silver_path,
                    [event(CONFIRMED, new_time(12), holder_ref="later-holder")],
                )
                query.processAllAvailable()
                append_events(
                    spark,
                    silver_path,
                    [event(RELEASED, new_time(13), holder_ref="later-holder")],
                )
                query.processAllAvailable()
                assert query.exception() is None

                first_window = [
                    row for row in read_metrics(spark, metrics_path)
                    if row.resource_id == "resource-a"
                    and row.window_start == datetime(2026, 9, 15, 10, 0)
                ]
                assert len(first_window) == 1
                assert first_window[0].created_count == 1
                assert first_window[0].attempt_count == 1
                assert (
                    sum(progress["numInputRows"] for progress in progress_rows(query))
                    == 3
                )
            finally:
                query.stop()
        finally:
            spark.stop()


def test_out_of_order_within_delay_counts_and_event_after_watermark_does_not():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [event(CONFIRMED, datetime(2026, 9, 15, 11, 0), "seed-resource")],
                "overwrite",
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                append_events(spark, silver_path, [event(CREATED, new_time(1))])
                query.processAllAvailable()
                append_events(spark, silver_path, [event(CONFIRMED, new_time(8))])
                query.processAllAvailable()
                # 10:04 is behind the observed 10:08 event, but inside the 5-minute delay.
                append_events(
                    spark,
                    silver_path,
                    [event(REJECTED, new_time(4), holder_ref="holder-2")],
                )
                query.processAllAvailable()
                append_events(spark, silver_path, [event(RELEASED, new_time(12))])
                query.processAllAvailable()
                append_events(spark, silver_path, [event(EXPIRED, new_time(13))])
                query.processAllAvailable()

                first_window = [
                    row for row in read_metrics(spark, metrics_path)
                    if row.window_start == datetime(2026, 9, 15, 10, 0)
                ]
                assert len(first_window) == 1
                assert first_window[0].created_count == 1
                assert first_window[0].rejected_count == 1
                assert first_window[0].attempt_count == 2

                source_count_before_late_event = (
                    spark.read.format("delta").load(silver_path).count()
                )
                append_events(
                    spark,
                    silver_path,
                    [event(CREATED, new_time(2), holder_ref="late-holder")],
                )
                query.processAllAvailable()
                assert query.exception() is None

                # The valid late input is still in Silver, but it does not change finalized metrics.
                assert (
                    spark.read.format("delta").load(silver_path).count()
                    == source_count_before_late_event + 1
                )
                first_window_after_late = [
                    row for row in read_metrics(spark, metrics_path)
                    if row.window_start == datetime(2026, 9, 15, 10, 0)
                ]
                assert len(first_window_after_late) == 1
                assert first_window_after_late[0].created_count == 1
                assert first_window_after_late[0].rejected_count == 1
                progress = query.lastProgress
                assert (
                    progress["eventTime"]["watermark"]
                    >= "2026-09-15T10:05:00.000Z"
                )
                assert sum(
                    state.get("numRowsDroppedByWatermark", 0)
                    for item in progress_rows(query)
                    for state in item["stateOperators"]
                ) >= 1
            finally:
                query.stop()
        finally:
            spark.stop()


def test_checkpoint_restart_restores_open_window_and_keeps_one_final_row():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [event(CONFIRMED, datetime(2026, 9, 15, 11, 0), "seed-resource")],
                "overwrite",
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            append_events(spark, silver_path, [event(CREATED, new_time(1))])
            query.processAllAvailable()
            assert read_metrics(spark, metrics_path) == []
            assert query.lastProgress["stateOperators"]
            query.stop()

            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                append_events(spark, silver_path, [event(CONFIRMED, new_time(12))])
                query.processAllAvailable()
                append_events(spark, silver_path, [event(RELEASED, new_time(13))])
                query.processAllAvailable()
                assert query.exception() is None
                first_window = [
                    row for row in read_metrics(spark, metrics_path)
                    if row.window_start == datetime(2026, 9, 15, 10, 0)
                ]
                assert len(first_window) == 1
                assert first_window[0].created_count == 1
            finally:
                query.stop()

            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                query.processAllAvailable()
                assert query.exception() is None
                first_window = [
                    row for row in read_metrics(spark, metrics_path)
                    if row.window_start == datetime(2026, 9, 15, 10, 0)
                ]
                assert len(first_window) == 1
            finally:
                query.stop()
        finally:
            spark.stop()


def test_first_batch_failure_recovery_keeps_live_event_once():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [event(CONFIRMED, datetime(2026, 9, 15, 11, 0), "seed-resource")],
                "overwrite",
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)
            initialize_metrics_table(spark, metrics_path)
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            os.chmod(metrics_path, 0o555)
            os.chmod(f"{metrics_path}/_delta_log", 0o555)
            try:
                append_events(spark, silver_path, [event(CREATED, new_time(1))])
                try:
                    query.processAllAvailable()
                except Exception:
                    pass
                assert query.exception() is not None
            finally:
                query.stop()
                os.chmod(f"{metrics_path}/_delta_log", 0o755)
                os.chmod(metrics_path, 0o755)

            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                query.processAllAvailable()
                append_events(spark, silver_path, [event(CONFIRMED, new_time(12))])
                query.processAllAvailable()
                assert query.exception() is None
                rows = first_window(spark, metrics_path)
                assert len(rows) == 1
                assert rows[0].created_count == 1
            finally:
                query.stop()
        finally:
            spark.stop()


def test_restart_before_first_successful_batch_reads_events_that_arrive_during_downtime():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [event(CONFIRMED, datetime(2026, 9, 15, 11, 0), "seed-resource")],
                "overwrite",
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)
            initialize_metrics_table(spark, metrics_path)
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            query.stop()

            # This event arrives while H5 is down, before its first data batch succeeds.
            append_events(spark, silver_path, [event(CREATED, new_time(1))])
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                query.processAllAvailable()
                append_events(spark, silver_path, [event(CONFIRMED, new_time(12))])
                query.processAllAvailable()
                assert query.exception() is None
                rows = first_window(spark, metrics_path)
                assert len(rows) == 1
                assert rows[0].created_count == 1
            finally:
                query.stop()
        finally:
            spark.stop()


def test_startup_race_keeps_commit_after_version_check_once():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [event(CONFIRMED, datetime(2026, 9, 15, 11, 0), "seed-resource")],
                "overwrite",
            )
            initialize_metrics_table(spark, metrics_path)
            real_latest_version = window_metrics._latest_version
            checks = {"count": 0, "injected": False}

            def latest_version_with_race(spark_arg, path):
                version = real_latest_version(spark_arg, path)
                checks["count"] += 1
                if checks["count"] == 2:
                    append_events(
                        spark,
                        silver_path,
                        [event(CREATED, new_time(1))],
                    )
                    checks["injected"] = True
                return version

            with patch.object(
                window_metrics,
                "_latest_version",
                side_effect=latest_version_with_race,
            ):
                query = start_query(
                    spark,
                    silver_path,
                    metrics_path,
                    checkpoint_path,
                )
            try:
                assert checks["count"] >= 2
                assert checks["injected"] is True
                append_events(
                    spark,
                    silver_path,
                    [event(REJECTED, new_time(4), holder_ref="later-holder")],
                )
                query.processAllAvailable()
                append_events(
                    spark,
                    silver_path,
                    [event(CONFIRMED, new_time(12))],
                )
                query.processAllAvailable()
                assert query.exception() is None
                rows = first_window(spark, metrics_path)
                assert len(rows) == 1
                assert rows[0].created_count == 1
                assert rows[0].rejected_count == 1
                assert rows[0].attempt_count == 2
            finally:
                query.stop()
        finally:
            spark.stop()


def test_quiet_start_waits_for_persisted_boundary():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [event(CONFIRMED, datetime(2026, 9, 15, 11, 0), "seed-resource")],
                "overwrite",
            )
            checked = Event()
            cancelled = Event()
            result = {}
            real_latest_version = window_metrics._latest_version
            checks = {"count": 0}

            def latest_version_while_quiet(spark_arg, path):
                if cancelled.is_set():
                    raise RuntimeError("Quiet-start check cancelled")
                version = real_latest_version(spark_arg, path)
                checks["count"] += 1
                if checks["count"] == 2:
                    checked.set()
                return version

            def wait_for_starting_version():
                try:
                    result["version"] = window_metrics._wait_for_starting_version(
                        spark,
                        silver_path,
                        checkpoint_path,
                    )
                except Exception as error:
                    result["error"] = error

            with patch.object(
                window_metrics,
                "_latest_version",
                side_effect=latest_version_while_quiet,
            ):
                waiter = Thread(target=wait_for_starting_version, daemon=True)
                waiter.start()
                try:
                    assert checked.wait(10)
                    assert "version" not in result
                    append_metadata_commit(spark, silver_path)
                    waiter.join(30)
                    assert not waiter.is_alive()
                    assert "error" not in result
                    assert result["version"] == 1
                finally:
                    cancelled.set()
                    waiter.join(5)
        finally:
            spark.stop()


def test_non_append_h4_commit_fails_instead_of_being_skipped():
    from delta.tables import DeltaTable

    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        try:
            append_events(
                spark,
                silver_path,
                [
                    Row(
                        eventId="seed-event",
                        eventType=CREATED,
                        occurredAt=new_time(1),
                        resourceId="resource-a",
                        holderRef="holder-1",
                    )
                ],
                "overwrite",
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                DeltaTable.forPath(spark, silver_path).update(
                    condition="eventId = 'seed-event'",
                    set={"holderRef": "'updated-holder'"},
                )
                try:
                    query.processAllAvailable()
                except Exception as error:
                    assert (
                        "change" in str(error).lower()
                        or "append" in str(error).lower()
                    )
                else:
                    raise AssertionError("H5 silently accepted a non-append H4 commit")
                assert query.exception() is not None
            finally:
                query.stop()
        finally:
            spark.stop()


def bronze_event(spark, event_id, event_type, occurred_at, offset):
    payload = {
        CREATED: {
            "holdId": HOLD_ID,
            "expiresAt": (occurred_at + timedelta(minutes=15)).isoformat() + "Z",
        },
        CONFIRMED: {"holdId": HOLD_ID},
        RELEASED: {"holdId": HOLD_ID},
        EXPIRED: {
            "holdId": HOLD_ID,
            "scheduledExpiresAt": (occurred_at - timedelta(minutes=1)).isoformat() + "Z",
        },
        REJECTED: {
            "reason": "INSUFFICIENT_AVAILABILITY",
            "requestedUnits": 1,
            "availableUnits": 0,
        },
    }[event_type]
    value = json.dumps(
        {
            "eventId": event_id,
            "eventType": event_type,
            "eventVersion": 1,
            "occurredAt": occurred_at.isoformat() + "Z",
            "resourceId": RESOURCE_ID,
            "holderRef": "literal-holder",
            "payload": payload,
        }
    )
    return spark.createDataFrame(
        [
            Row(
                key=RESOURCE_ID,
                value=value,
                topic="reservation.events.v1",
                partition=0,
                offset=offset,
                timestamp=occurred_at,
            )
        ],
        BRONZE_SCHEMA,
    )


def test_successive_h4_insert_only_merge_commits_stream_and_duplicate_publication_counts_once():
    spark = spark_session()
    with TemporaryDirectory() as root:
        silver_path = f"{root}/silver_events"
        metrics_path = f"{root}/gold/windows"
        checkpoint_path = f"{root}/checkpoint/window_metrics"
        quarantine_path = f"{root}/quarantine"
        try:
            # First accepted event initializes H4's Delta table before H5 starts.
            process_batch(
                bronze_event(
                    spark,
                    EVENT_IDS[0],
                    CREATED,
                    datetime(2026, 9, 15, 11, 0),
                    1,
                ),
                0,
                silver_path,
                quarantine_path,
            )
            window_metrics._resolve_starting_version(
                spark,
                silver_path,
                checkpoint_path,
            )
            append_metadata_commit(spark, silver_path)
            query = start_query(spark, silver_path, metrics_path, checkpoint_path)
            try:
                created = bronze_event(
                    spark, EVENT_IDS[1], CREATED, new_time(1), 2
                )
                process_batch(created, 1, silver_path, quarantine_path)
                query.processAllAvailable()

                # Same business event, new Bronze offset: H4 must not append it again.
                process_batch(
                    bronze_event(spark, EVENT_IDS[1], CREATED, new_time(1), 3),
                    2,
                    silver_path,
                    quarantine_path,
                )
                query.processAllAvailable()

                process_batch(
                    bronze_event(spark, EVENT_IDS[2], REJECTED, new_time(4), 4),
                    3,
                    silver_path,
                    quarantine_path,
                )
                query.processAllAvailable()
                process_batch(
                    bronze_event(spark, EVENT_IDS[3], CONFIRMED, new_time(12), 5),
                    4,
                    silver_path,
                    quarantine_path,
                )
                query.processAllAvailable()
                process_batch(
                    bronze_event(spark, EVENT_IDS[4], RELEASED, new_time(13), 6),
                    5,
                    silver_path,
                    quarantine_path,
                )
                query.processAllAvailable()
                assert query.exception() is None

                assert spark.read.format("delta").load(silver_path).count() == 5
                first_window = [
                    row for row in read_metrics(spark, metrics_path)
                    if row.window_start == datetime(2026, 9, 15, 10, 0)
                ]
                assert len(first_window) == 1
                assert first_window[0].created_count == 1
                assert first_window[0].rejected_count == 1
                assert first_window[0].attempt_count == 2
                assert 1 <= first_window[0].approx_distinct_holders <= 2
                assert (
                    sum(progress["numInputRows"] for progress in progress_rows(query))
                    == 4
                )
            finally:
                query.stop()
        finally:
            spark.stop()


if __name__ == "__main__":
    tests = [
        test_latest_start_skips_existing_commits_and_quiet_open_window_is_not_written,
        test_out_of_order_within_delay_counts_and_event_after_watermark_does_not,
        test_checkpoint_restart_restores_open_window_and_keeps_one_final_row,
        test_first_batch_failure_recovery_keeps_live_event_once,
        test_restart_before_first_successful_batch_reads_events_that_arrive_during_downtime,
        test_startup_race_keeps_commit_after_version_check_once,
        test_quiet_start_waits_for_persisted_boundary,
        test_non_append_h4_commit_fails_instead_of_being_skipped,
        test_successive_h4_insert_only_merge_commits_stream_and_duplicate_publication_counts_once,
    ]
    if len(sys.argv) > 1:
        by_name = {test.__name__: test for test in tests}
        tests = [by_name[name] for name in sys.argv[1:]]
    for test in tests:
        print(f"RUN {test.__name__}", flush=True)
        test()
    print("NEXA_WINDOW_METRICS_STREAM_TESTS_OK")
