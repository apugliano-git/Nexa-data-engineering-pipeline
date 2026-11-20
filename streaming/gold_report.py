from pyspark.sql import DataFrame, SparkSession


WINDOW_METRICS_PATH = "/opt/nexa/data/gold/windows"


def read_report(spark: SparkSession, metrics_path: str = WINDOW_METRICS_PATH) -> DataFrame:
    spark.read.format("delta").load(metrics_path).createOrReplaceTempView(
        "nexa_window_metrics"
    )
    return spark.sql("""
        SELECT *,
            'availability_pressure_v1' AS rule_id,
            20 AS min_attempts,
            CAST(0.5 AS DOUBLE) AS min_rejection_rate,
            CASE WHEN attempt_count > 0
                THEN CAST(rejected_count AS DOUBLE) / attempt_count
                ELSE CAST(NULL AS DOUBLE)
            END AS rejection_rate,
            -- Compare the fixed 50% threshold exactly, even at signed-long limits.
            attempt_count >= 20
                AND CAST(rejected_count AS DECIMAL(20, 0)) * 2
                    >= CAST(attempt_count AS DECIMAL(20, 0))
                AS availability_pressure
        FROM nexa_window_metrics
    """)


def main():
    spark = (
        SparkSession.builder.appName("nexa-gold-report")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.jsonGenerator.ignoreNullFields", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        report = read_report(spark).orderBy("window_start", "resource_id")
        for row in report.toJSON().toLocalIterator():
            print(row, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
