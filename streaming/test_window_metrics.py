from datetime import datetime
import json
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from pyspark.sql import Row, SparkSession
import silver_ingest
import window_metrics
from window_metrics import (
    _read_starting_version,
    _wait_for_starting_version,
    _write_starting_version,
    aggregate_window_metrics,
)


CREATED = "RESERVATION_HOLD_CREATED"
CONFIRMED = "RESERVATION_CONFIRMED"
RELEASED = "RESERVATION_RELEASED"
EXPIRED = "RESERVATION_EXPIRED"
REJECTED = "RESERVATION_REJECTED"


def spark_session():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("nexa-window-metrics-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def event(event_type, occurred_at, resource_id, holder_ref):
    return Row(
        eventType=event_type,
        occurredAt=occurred_at,
        resourceId=resource_id,
        holderRef=holder_ref,
    )


def test_starting_version_sidecar_rejects_nonobject_json():
    with TemporaryDirectory() as root:
        path = Path(root) / "starting_version.json"
        for payload in (None, [], "sidecar", 42, True):
            path.write_text(json.dumps(payload), encoding="utf-8")
            with TestCase().assertRaisesRegex(RuntimeError, "Invalid H5 starting-version sidecar"):
                _read_starting_version(str(path), "/silver")


def test_starting_version_cannot_wait_beyond_the_next_source_commit():
    with patch("window_metrics._resolve_starting_version", return_value=10), patch(
        "window_metrics._latest_version", return_value=1
    ), patch("window_metrics.time.sleep", side_effect=AssertionError("unexpected wait")), patch(
        "window_metrics.logger.info"
    ) as ready:
        with TestCase().assertRaisesRegex(RuntimeError, "ahead of the source"):
            _wait_for_starting_version(None, "/silver", "/checkpoint")
        ready.assert_not_called()


def test_starting_version_sidecar_rejects_invalid_encoding():
    with TemporaryDirectory() as root:
        path = Path(root) / "starting_version.json"
        path.write_bytes(b"\xff")
        with TestCase().assertRaisesRegex(RuntimeError, "Cannot read H5 starting-version sidecar"):
            _read_starting_version(str(path), "/silver")


def test_starting_version_sidecar_validates_version_and_preserves_legacy_format():
    with TemporaryDirectory() as root:
        path = Path(root) / "starting_version.json"
        invalid_payloads = [
            {},
            {"silver_path": "/other", "starting_version": 1},
        ] + [
            {"silver_path": "/silver", "starting_version": version}
            for version in (None, False, -1, 1.5, "1", 2**63, 2**100)
        ]
        for payload in invalid_payloads:
            path.write_text(json.dumps(payload), encoding="utf-8")
            with TestCase().assertRaisesRegex(RuntimeError, "Invalid H5 starting-version sidecar"):
                _read_starting_version(str(path), "/silver")

        for version in (0, 1, 2**63 - 1):
            _write_starting_version(str(path), "/silver", version)
            assert json.loads(path.read_text(encoding="utf-8")) == {
                "silver_path": "/silver", "starting_version": version,
            }
            assert _read_starting_version(str(path), "/silver") == version


def test_waiting_services_see_a_table_whose_first_commit_was_in_progress():
    spark = spark_session()
    try:
        with TemporaryDirectory() as root:
            spark.range(1).write.format("delta").save(root + "/source")
            for module in (silver_ingest, window_metrics):
                path = f"{root}/{module.__name__}"
                # The other service has created the log directory, but not commit 0.
                os.makedirs(path + "/_delta_log")
                sleeps = []

                def commit_while_waiting(seconds):
                    sleeps.append(seconds)
                    assert len(sleeps) < 5, f"{module.__name__} never saw the committed table"
                    if len(sleeps) == 2:
                        shutil.copytree(root + "/source", path, dirs_exist_ok=True)

                with patch.object(module, "time") as clock, patch.object(module, "logger"):
                    clock.sleep.side_effect = commit_while_waiting
                    module.wait_for_delta_table(spark, path)
                assert len(sleeps) == 2, module.__name__
    finally:
        spark.stop()


def test_metrics_count_each_event_type_per_resource_and_window():
    spark = spark_session()
    try:
        rows = [
            event(CREATED, datetime(2026, 9, 15, 10, 1), "resource-a", "holder-1"),
            event(CREATED, datetime(2026, 9, 15, 10, 4), "resource-a", "holder-1"),
            event(REJECTED, datetime(2026, 9, 15, 10, 4), "resource-a", "holder-2"),
            event(CONFIRMED, datetime(2026, 9, 15, 10, 2), "resource-a", "holder-3"),
            event(RELEASED, datetime(2026, 9, 15, 10, 3), "resource-a", "holder-4"),
            event(EXPIRED, datetime(2026, 9, 15, 10, 4), "resource-a", "holder-5"),
            event(CONFIRMED, datetime(2026, 9, 15, 10, 2), "resource-b", "holder-6"),
            event(RELEASED, datetime(2026, 9, 15, 10, 3), "resource-b", "holder-7"),
            event(CREATED, datetime(2026, 9, 15, 10, 5), "resource-a", "holder-8"),
        ]
        result = (
            aggregate_window_metrics(spark.createDataFrame(rows), with_watermark=False)
            .orderBy("resource_id", "window_start")
            .collect()
        )

        assert [
            (
                row.resource_id,
                row.window_start,
                row.window_end,
                row.created_count,
                row.confirmed_count,
                row.released_count,
                row.expired_count,
                row.rejected_count,
                row.attempt_count,
            )
            for row in result
        ] == [
            (
                "resource-a",
                datetime(2026, 9, 15, 10, 0),
                datetime(2026, 9, 15, 10, 5),
                2,
                1,
                1,
                1,
                1,
                3,
            ),
            (
                "resource-a",
                datetime(2026, 9, 15, 10, 5),
                datetime(2026, 9, 15, 10, 10),
                1,
                0,
                0,
                0,
                0,
                1,
            ),
            (
                "resource-b",
                datetime(2026, 9, 15, 10, 0),
                datetime(2026, 9, 15, 10, 5),
                0,
                1,
                1,
                0,
                0,
                0,
            ),
        ]
        assert 0 < result[0].approx_distinct_holders <= 3
        assert 0 < result[1].approx_distinct_holders <= 1
        assert result[2].approx_distinct_holders == 0
    finally:
        spark.stop()


def test_attempt_holder_estimate_tracks_combined_population_near_exact_reference():
    spark = spark_session()
    try:
        created_holders = [f"holder-{index}" for index in range(3000)]
        rejected_holders = [f"holder-{index}" for index in range(2000, 4000)]
        rows = [
            event(CREATED, datetime(2026, 9, 15, 10, 1), "resource-a", holder)
            for holder in created_holders
        ] + [
            event(REJECTED, datetime(2026, 9, 15, 10, 2), "resource-a", holder)
            for holder in rejected_holders
        ] + [
            event(CONFIRMED, datetime(2026, 9, 15, 10, 3), "resource-a", "lifecycle-only")
        ]
        row = aggregate_window_metrics(
            spark.createDataFrame(rows), with_watermark=False
        ).first()
        exact_reference = len(set(created_holders) | set(rejected_holders))

        assert row.attempt_count == 5000
        assert exact_reference == 4000
        # A deterministic fixture sanity band, not a guaranteed HLL error bound.
        assert abs(row.approx_distinct_holders - exact_reference) / exact_reference <= 0.10
    finally:
        spark.stop()


if __name__ == "__main__":
    test_starting_version_cannot_wait_beyond_the_next_source_commit()
    test_starting_version_sidecar_rejects_nonobject_json()
    test_starting_version_sidecar_rejects_invalid_encoding()
    test_starting_version_sidecar_validates_version_and_preserves_legacy_format()
    test_waiting_services_see_a_table_whose_first_commit_was_in_progress()
    test_metrics_count_each_event_type_per_resource_and_window()
    test_attempt_holder_estimate_tracks_combined_population_near_exact_reference()
    print("NEXA_WINDOW_METRICS_TESTS_OK")
