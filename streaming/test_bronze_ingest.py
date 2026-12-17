from datetime import datetime, timezone
from unittest.mock import MagicMock, PropertyMock, call, patch

from pyspark.sql import Row, SparkSession

from bronze_ingest import to_bronze
import bronze_ingest


def test_main_reports_ready_after_source_progress_and_propagates_startup_failure():
    for fail in (False, True):
        spark = MagicMock()
        bronze = MagicMock()
        query = bronze.writeStream.format.return_value.outputMode.return_value.option.return_value.start.return_value
        type(query).lastProgress = PropertyMock(side_effect=[None, {"batchId": 0}])
        query.awaitTermination.side_effect = RuntimeError("source failed") if fail else [False, None]
        with patch.object(bronze_ingest, "SparkSession") as session, patch.object(
            bronze_ingest, "to_bronze", return_value=bronze
        ), patch.object(bronze_ingest, "assert_topic_continues"), patch.object(
            bronze_ingest.logger, "info"
        ) as ready:
            session.builder.appName.return_value.getOrCreate.return_value = spark
            if fail:
                try:
                    bronze_ingest.main()
                except RuntimeError as error:
                    assert str(error) == "source failed"
                else:
                    raise AssertionError("Source startup failure was ignored")
                ready.assert_not_called()
            else:
                bronze_ingest.main()
                assert query.awaitTermination.call_args_list == [call(1), call()]
                ready.assert_called_once_with(
                    "NEXA_BRONZE_SOURCE_READY checkpoint=%s", bronze_ingest.CHECKPOINT_PATH
                )
            spark.stop.assert_called_once()


def test_main_does_not_open_the_stream_when_the_topic_was_recreated():
    spark = MagicMock()
    with patch.object(bronze_ingest, "SparkSession") as session, patch.object(
        bronze_ingest, "assert_topic_continues", side_effect=RuntimeError("recreated")
    ), patch.object(bronze_ingest.logger, "exception"):
        session.builder.appName.return_value.getOrCreate.return_value = spark
        try:
            bronze_ingest.main()
        except RuntimeError as error:
            assert str(error) == "recreated"
        else:
            raise AssertionError("Bronze ignored a recreated topic")
    spark.readStream.format.assert_not_called()
    spark.stop.assert_called_once()


def test_to_bronze_preserves_raw_value_and_kafka_metadata():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("nexa-bronze-projection-test")
        .getOrCreate()
    )
    try:
        source = spark.createDataFrame(
            [
                Row(
                    key=bytearray(b"resource-1"),
                    value=bytearray(
                        b'{"eventId":"event-1","payload":{"holdId":"hold-1"}}'
                    ),
                    topic="reservation.events.v1",
                    partition=2,
                    offset=41,
                    timestamp=datetime(2026, 9, 4, 12, 0, tzinfo=timezone.utc),
                )
            ]
        )

        row = to_bronze(source).first()

        assert row.asDict() == {
            "key": "resource-1",
            "value": '{"eventId":"event-1","payload":{"holdId":"hold-1"}}',
            "topic": "reservation.events.v1",
            "partition": 2,
            "offset": 41,
            "timestamp": datetime(2026, 9, 4, 12, 0),
        }
    finally:
        spark.stop()


if __name__ == "__main__":
    test_main_reports_ready_after_source_progress_and_propagates_startup_failure()
    test_main_does_not_open_the_stream_when_the_topic_was_recreated()
    test_to_bronze_preserves_raw_value_and_kafka_metadata()
    print("NEXA_BRONZE_PROJECTION_TEST_OK")
