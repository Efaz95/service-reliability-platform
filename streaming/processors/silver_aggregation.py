import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, sum as spark_sum, avg, expr
)

from delta.tables import DeltaTable

from processors.config import (
    BRONZE_PATH, SILVER_PATH,
    SILVER_CHECKPOINT,
    WATERMARK_DELAY, WINDOW_DURATION, SLIDE_DURATION, TRIGGER_INTERVAL
)


def wait_for_bronze(bronze_path: str, timeout_seconds: int = 600, poll_interval: int = 5) -> None:
    """
    Ensure the Bronze Delta table exists before starting Silver.
    This prevents startup crashes on a clean boot when Bronze hasn't written yet.
    """
    delta_log_path = os.path.join(bronze_path, "_delta_log")
    start = time.time()

    while time.time() - start < timeout_seconds:
        if os.path.exists(delta_log_path):
            return
        time.sleep(poll_interval)

    raise RuntimeError(
        f"Bronze Delta table not found at {bronze_path}. Did spark-bronze start?"
    )


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def upsert_to_delta(batch_df, batch_id: int):
    row_count = batch_df.count()
    print(f"[SILVER] Batch {batch_id}: {row_count} rows to write")
    
    if row_count == 0:
        print(f"[SILVER] Batch {batch_id}: empty, skipping")
        return
    
    # Show sample of what we're writing
    print(f"[SILVER] Sample window_end times:")
    batch_df.select("window_end").distinct().orderBy(col("window_end").desc()).show(5, False)
    
    # Create silver table if it doesn't exist yet
    if not DeltaTable.isDeltaTable(batch_df.sparkSession, SILVER_PATH):
        (
            batch_df.write.format("delta")
            .mode("overwrite")
            .save(SILVER_PATH)
        )
        return

    delta_tbl = DeltaTable.forPath(batch_df.sparkSession, SILVER_PATH)

    # Merge keys: window_start, window_end, service, region
    (
        delta_tbl.alias("t")
        .merge(
            batch_df.alias("s"),
            "t.window_start = s.window_start AND "
            "t.window_end = s.window_end AND "
            "t.service = s.service AND "
            "t.region = s.region"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    spark = build_spark("silver-aggregation")

    # Wait for Bronze to create the Delta log on fresh boots
    wait_for_bronze(BRONZE_PATH)

    bronze = spark.readStream.format("delta").load(BRONZE_PATH)

    # mark errors
    bronze2 = bronze.withColumn("is_error", expr("CASE WHEN status_code >= 400 THEN 1 ELSE 0 END"))

    metrics = (
        bronze2
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            window(col("event_time"), WINDOW_DURATION, SLIDE_DURATION).alias("w"),
            col("service"),
            col("region"),
        )
        .agg(
            count("*").alias("request_count"),
            spark_sum("is_error").alias("error_count"),
            avg("latency_ms").alias("avg_latency_ms"),
            expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms"),
        )
        .withColumn("error_rate", col("error_count") / col("request_count"))
        .select(
            col("w.start").alias("window_start"),
            col("w.end").alias("window_end"),
            "service",
            "region",
            "request_count",
            "error_count",
            "error_rate",
            "avg_latency_ms",
            "p95_latency_ms",
        )
    )

    (
        metrics.writeStream
        .outputMode("update")
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .foreachBatch(upsert_to_delta)
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
