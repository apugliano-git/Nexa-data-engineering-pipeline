import json
import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    approx_count_distinct,
    col,
    lit,
    sum as spark_sum,
    when,
    window,
)


SILVER_EVENTS_PATH = "/opt/nexa/data/silver_events"
WINDOW_METRICS_PATH = "/opt/nexa/data/gold/windows"
WINDOW_METRICS_CHECKPOINT_PATH = "/opt/nexa/data/checkpoint/window_metrics"
WINDOW_DURATION = "5 minutes"
WATERMARK_DELAY = "5 minutes"
APPROX_RSD = 0.05
STARTING_VERSION_SUFFIX = ".starting_version.json"

EVENT_COUNTS = {
    "RESERVATION_HOLD_CREATED": "created_count",
    "RESERVATION_CONFIRMED": "confirmed_count",
    "RESERVATION_RELEASED": "released_count",
    "RESERVATION_EXPIRED": "expired_count",
    "RESERVATION_REJECTED": "rejected_count",
}
ATTEMPT_EVENT_TYPES = (
    "RESERVATION_HOLD_CREATED",
    "RESERVATION_REJECTED",
)

logger = logging.getLogger("nexa.window_metrics")


def _starting_version_path(checkpoint_path: str) -> str:
    return f"{checkpoint_path}{STARTING_VERSION_SUFFIX}"


def _checkpoint_has_state(checkpoint_path: str) -> bool:
    if not os.path.isdir(checkpoint_path):
        return False
    with os.scandir(checkpoint_path) as entries:
        return any(entries)


def _read_starting_version(path: str, silver_path: str) -> int:
    try:
        with open(path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Cannot read H5 starting-version sidecar {path}") from exc

    if not isinstance(payload, dict):
        raise RuntimeError(f"Invalid H5 starting-version sidecar {path}")

    starting_version = payload.get("starting_version")
    if payload.get("silver_path") != silver_path or (
        isinstance(starting_version, bool)
        or not isinstance(starting_version, int)
        or starting_version < 0
        or starting_version > 2**63 - 1
    ):
        raise RuntimeError(f"Invalid H5 starting-version sidecar {path}")
    return starting_version


def _write_starting_version(path: str, silver_path: str, starting_version: int) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    temporary_path = f"{path}.tmp-{os.getpid()}"
    try:
        with open(temporary_path, "w", encoding="utf-8") as handle:
            json.dump(
                {
                    "silver_path": silver_path,
                    "starting_version": starting_version,
                },
                handle,
                sort_keys=True,
            )
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, path)
    finally:
        if os.path.exists(temporary_path):
            os.unlink(temporary_path)


def _resolve_starting_version(
    spark: SparkSession,
    silver_path: str,
    checkpoint_path: str,
) -> int:
    sidecar_path = _starting_version_path(checkpoint_path)
    if os.path.exists(sidecar_path):
        return _read_starting_version(sidecar_path, silver_path)

    if _checkpoint_has_state(checkpoint_path):
        raise RuntimeError(
            "H5 checkpoint has state but its live-only starting-version sidecar is missing: "
            f"{sidecar_path}"
        )

    starting_version = _latest_version(spark, silver_path) + 1
    _write_starting_version(sidecar_path, silver_path, starting_version)
    return starting_version


def _latest_version(spark: SparkSession, silver_path: str) -> int:
    from delta.tables import DeltaTable

    latest = (
        DeltaTable.forPath(spark, silver_path)
        .history(1)
        .select("version")
        .first()
    )
    if latest is None:
        raise RuntimeError(f"H4 Silver Delta history is empty at {silver_path}")
    return int(latest["version"])


def _wait_for_starting_version(
    spark: SparkSession,
    silver_path: str,
    checkpoint_path: str,
) -> int:
    starting_version = _resolve_starting_version(
        spark,
        silver_path,
        checkpoint_path,
    )
    latest_version = _latest_version(spark, silver_path)
    if starting_version > latest_version + 1:
        raise RuntimeError("Saved H5 starting version is ahead of the source; restore paired state")
    logger.info(
        "NEXA_WINDOW_BOUNDARY_READY starting_version=%s checkpoint=%s",
        starting_version,
        checkpoint_path,
    )
    while latest_version < starting_version:
        logger.info(
            "Waiting for H5 live-only starting version %s at %s",
            starting_version,
            silver_path,
        )
        time.sleep(1)
        latest_version = _latest_version(spark, silver_path)
    return starting_version


def aggregate_window_metrics(events_df: DataFrame, with_watermark: bool = True) -> DataFrame:
    events = events_df
    if with_watermark:
        events = events.withWatermark("occurredAt", WATERMARK_DELAY)

    counts = [
        spark_sum(when(col("eventType") == event_type, lit(1)).otherwise(lit(0)))
        .cast("long")
        .alias(output_name)
        for event_type, output_name in EVENT_COUNTS.items()
    ]
    attempts = when(
        col("eventType").isin(*ATTEMPT_EVENT_TYPES), col("holderRef")
    )

    aggregated = (
        events.groupBy(window("occurredAt", WINDOW_DURATION), col("resourceId"))
        .agg(
            *counts,
            approx_count_distinct(attempts, APPROX_RSD)
            .cast("long")
            .alias("approx_distinct_holders"),
        )
        .withColumn(
            "attempt_count",
            (col("created_count") + col("rejected_count")).cast("long"),
        )
    )
    return aggregated.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("resourceId").alias("resource_id"),
        "created_count",
        "confirmed_count",
        "released_count",
        "expired_count",
        "rejected_count",
        "attempt_count",
        "approx_distinct_holders",
    )


def start_window_metrics_query(
    spark: SparkSession,
    silver_path: str = SILVER_EVENTS_PATH,
    metrics_path: str = WINDOW_METRICS_PATH,
    checkpoint_path: str = WINDOW_METRICS_CHECKPOINT_PATH,
):
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, silver_path):
        raise RuntimeError(
            f"No committed H4 Silver Delta source exists at {silver_path}"
        )

    starting_version = _wait_for_starting_version(
        spark,
        silver_path,
        checkpoint_path,
    )

    silver_stream = (
        spark.readStream
        .format("delta")
        .option("startingVersion", str(starting_version))
        .load(silver_path)
    )
    return (
        aggregate_window_metrics(silver_stream)
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .queryName("nexa-window-metrics")
        .start(metrics_path)
    )


def wait_for_delta_table(spark, path):
    """Wait until another service commits the table."""
    from delta.tables import DeltaTable

    while not DeltaTable.isDeltaTable(spark, path):
        logger.warning("Waiting for a committed Delta table at %s", path)
        time.sleep(1)
        # Delta caches a log directory without commits as "no table" and never looks again.
        spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


def main():
    spark = (
        SparkSession.builder
        .appName("nexa-window-metrics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        wait_for_delta_table(spark, SILVER_EVENTS_PATH)

        logger.info(
            "Starting resource window metrics source=%s output=%s checkpoint=%s "
            "window=%s watermark=%s",
            SILVER_EVENTS_PATH,
            WINDOW_METRICS_PATH,
            WINDOW_METRICS_CHECKPOINT_PATH,
            WINDOW_DURATION,
            WATERMARK_DELAY,
        )
        query = start_window_metrics_query(spark)
        last_logged_batch = None
        while not query.awaitTermination(15):
            progress = query.lastProgress
            if progress is None or progress.get("batchId") == last_logged_batch:
                continue
            state = [
                {
                    "rows": operator.get("numRowsTotal"),
                    "updated": operator.get("numRowsUpdated"),
                    "removed": operator.get("numRowsRemoved"),
                    "dropped_by_watermark": operator.get("numRowsDroppedByWatermark"),
                }
                for operator in progress.get("stateOperators", [])
            ]
            logger.info(
                "Window metrics progress batch=%s input_rows=%s watermark=%s state=%s",
                progress.get("batchId"),
                progress.get("numInputRows"),
                progress.get("eventTime", {}).get("watermark"),
                state,
            )
            last_logged_batch = progress.get("batchId")
    except Exception:
        logger.exception("Resource window metrics stopped with an error")
        raise
    finally:
        if query is not None:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    main()
