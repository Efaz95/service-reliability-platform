from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp

from processors.config import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC_EVENTS,
    BRONZE_PATH, BRONZE_CHECKPOINT,
    WATERMARK_DELAY, TRIGGER_INTERVAL
)
from processors.schemas import EVENT_SCHEMA


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        # Enable Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def main():
    spark = build_spark("bronze-ingestion")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC_EVENTS)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        # Convert event_time string -> timestamp for watermark/windowing
        .withColumn("event_time_ts", to_timestamp(col("event_time")))
        .drop("event_time")
        .withColumnRenamed("event_time_ts", "event_time")
    )

    # Watermark + dedupe by event_id
    cleaned = (
        parsed
        .withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicates(["event_id"])
    )

    (
        cleaned.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start(BRONZE_PATH)
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
