from datetime import datetime

from pyspark.sql import Row, SparkSession
from window_metrics import aggregate_window_metrics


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
    test_metrics_count_each_event_type_per_resource_and_window()
    test_attempt_holder_estimate_tracks_combined_population_near_exact_reference()
    print("NEXA_WINDOW_METRICS_TESTS_OK")
