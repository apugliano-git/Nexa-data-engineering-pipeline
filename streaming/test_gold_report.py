from datetime import datetime
from contextlib import redirect_stdout
import io
import json
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, LongType, TimestampType


def test_report_boundaries_and_delta_refresh():
    from gold_report import main, read_report

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("nexa-gold-report-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="nexa-gold-") as directory:
            metrics_path = directory + "/windows"
            schema = """window_start timestamp, window_end timestamp,
                resource_id string, created_count long, confirmed_count long,
                released_count long, expired_count long, rejected_count long,
                attempt_count long, approx_distinct_holders long"""
            # Include long counts whose doubling would overflow a signed long.
            cases = [
                ("zero", 0, 0, None, False),
                ("too-few", 9, 10, 10 / 19, False),
                ("below-rate", 11, 9, 0.45, False),
                ("at-boundary", 10, 10, 0.5, True),
                ("above-rate", 1, 20, 20 / 21, True),
                ("large-below", 4611686018427387904, 4611686018427387903,
                 0.5, False),
                ("large-above", 4611686018427387903, 4611686018427387904,
                 0.5, True),
            ]
            rows = [
                (datetime(2026, 11, 20, 12), datetime(2026, 11, 20, 12, 5),
                 name, created, 3, 2, 1, rejected, created + rejected, 4)
                for name, created, rejected, _, _ in cases
            ]
            metrics = spark.createDataFrame(rows, schema)
            metrics.limit(0).write.format("delta").save(metrics_path)
            assert read_report(spark, metrics_path).count() == 0
            metrics.write.format("delta").mode("append").save(metrics_path)
            report = read_report(spark, metrics_path)
            result = {row.resource_id: row for row in report.collect()}
            assert len(result) == len(cases)
            assert isinstance(report.schema["attempt_count"].dataType, LongType)
            assert isinstance(report.schema["window_start"].dataType, TimestampType)
            assert isinstance(report.schema["availability_pressure"].dataType, BooleanType)
            for name, created, rejected, rate, flag in cases:
                row = result[name]
                assert row.created_count == created
                assert row.rejected_count == rejected
                assert row.attempt_count == created + rejected
                assert row.rejection_rate == rate
                assert row.availability_pressure is flag
                assert row.rule_id == "availability_pressure_v1"
                assert row.min_attempts == 20
                assert row.min_rejection_rate == 0.5
                assert (row.confirmed_count, row.released_count, row.expired_count) == (3, 2, 1)
            # One constant drives both the published threshold and the flag.
            with patch.multiple("gold_report", MIN_ATTEMPTS=19, MIN_REJECTION_PERCENT=51):
                changed = {row.resource_id: row for row in read_report(spark, metrics_path).collect()}
            assert {(row.min_attempts, row.min_rejection_rate) for row in changed.values()} == {(19, 0.51)}
            assert changed["too-few"].availability_pressure is True
            assert changed["at-boundary"].availability_pressure is False
            # A new invocation observes later commits, without writing to the source.
            metrics.limit(1).write.format("delta").mode("append").save(metrics_path)
            assert read_report(spark, metrics_path).count() == len(cases) + 1
            history = spark.sql(f"DESCRIBE HISTORY delta.`{metrics_path}`").collect()
            assert len(history) == 3
            assert spark.read.format("delta").load(metrics_path).schema == metrics.schema
            output = io.StringIO()
            with patch("gold_report.read_report", return_value=read_report(spark, metrics_path)):
                with redirect_stdout(output):
                    main()
            lines = [json.loads(line) for line in output.getvalue().splitlines()]
            assert len(lines) == len(cases) + 1
            assert next(row for row in lines if row["resource_id"] == "zero")["rejection_rate"] is None
    finally:
        spark.stop()


if __name__ == "__main__":
    test_report_boundaries_and_delta_refresh()
    print("NEXA_GOLD_REPORT_TESTS_OK")
