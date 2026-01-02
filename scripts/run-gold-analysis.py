#!/usr/bin/env python3
"""
Gold Layer: Deploy Regression Analysis (Batch Job)

This script analyzes deploy events to detect performance regressions.
Run it manually or schedule it via cron after the streaming pipeline is running.

Usage:
    python scripts/run-gold-analysis.py

Requirements:
    - Bronze/Silver streaming must be running (docker compose up)
    - Producers must be running (./scripts/run-producers.sh)
    - Wait ~3-5 minutes for data to accumulate before running
"""

import os
import sys
import math
from datetime import datetime, timedelta
from typing import List, Optional

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max as spark_max, min as spark_min
from delta.tables import DeltaTable


# Configuration
SILVER_PATH = os.getenv("SILVER_PATH", "storage/silver/service_metrics")
GOLD_PATH = os.getenv("GOLD_PATH", "storage/gold/deploy_analysis")
DEPLOYS_PATH = os.getenv("DEPLOYS_PATH", "storage/gold/deploys")

# Thresholds
ERROR_RATE_THRESHOLD = float(os.getenv("ERROR_RATE_THRESHOLD", "0.50"))  # 50% increase
LATENCY_THRESHOLD = float(os.getenv("LATENCY_THRESHOLD", "0.30"))  # 30% increase
BASELINE_WINDOWS = int(os.getenv("BASELINE_WINDOWS", "3"))
COMPARISON_WINDOWS = int(os.getenv("COMPARISON_WINDOWS", "3"))


def build_spark() -> SparkSession:
    """Create SparkSession with Delta Lake support."""
    return (
        SparkSession.builder
        .appName("gold-batch-analysis")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")  # Disable UI for batch job
        .master("local[*]")
        .getOrCreate()
    )


def pct_change(after: Optional[float], before: Optional[float]) -> Optional[float]:
    """Calculate percentage change between two values."""
    if before is None or after is None:
        return None
    if before == 0:
        return 0.0 if after == 0 else float("inf")
    return (after - before) / before


def normalize_change(val: Optional[float]) -> Optional[float]:
    """Convert inf/NaN/None to None."""
    if val is None:
        return None
    if math.isinf(val) or math.isnan(val):
        return None
    return val


def analyze_deploy(spark, silver_df, deploy_time, service, region):
    """
    Analyze a single deploy event by comparing before/after metrics.
    Returns a dict with analysis results or None if not enough data.
    """
    service_filter = (col("service") == service) & (col("region") == region)

    # Get windows BEFORE deploy
    before_slice = (
        silver_df
        .filter(service_filter & (col("window_end") <= deploy_time))
        .orderBy(col("window_end").desc())
        .limit(BASELINE_WINDOWS)
    )
    before_count = before_slice.count()

    if before_count < BASELINE_WINDOWS:
        return None, f"Not enough before windows ({before_count}/{BASELINE_WINDOWS})"

    before_vals = before_slice.agg(
        avg("error_rate").alias("before_error_rate"),
        avg("p95_latency_ms").alias("before_p95_latency"),
    ).collect()[0]

    # Get windows AFTER deploy
    after_slice = (
        silver_df
        .filter(service_filter & (col("window_end") > deploy_time))
        .orderBy(col("window_end").asc())
        .limit(COMPARISON_WINDOWS)
    )
    after_count = after_slice.count()

    if after_count < COMPARISON_WINDOWS:
        return None, f"Not enough after windows ({after_count}/{COMPARISON_WINDOWS})"

    after_vals = after_slice.agg(
        avg("error_rate").alias("after_error_rate"),
        avg("p95_latency_ms").alias("after_p95_latency"),
    ).collect()[0]

    # Calculate changes
    error_rate_change = pct_change(after_vals.after_error_rate, before_vals.before_error_rate)
    latency_change = pct_change(after_vals.after_p95_latency, before_vals.before_p95_latency)

    error_rate_change_pct = normalize_change(error_rate_change * 100 if error_rate_change else None)
    latency_change_pct = normalize_change(latency_change * 100 if latency_change else None)

    # Determine regression
    regression_reasons = []
    if error_rate_change and not math.isinf(error_rate_change) and error_rate_change > ERROR_RATE_THRESHOLD:
        regression_reasons.append(f"error_rate +{error_rate_change_pct:.1f}%")
    if latency_change and not math.isinf(latency_change) and latency_change > LATENCY_THRESHOLD:
        regression_reasons.append(f"p95_latency +{latency_change_pct:.1f}%")

    return {
        "before_error_rate": before_vals.before_error_rate,
        "after_error_rate": after_vals.after_error_rate,
        "error_rate_change": error_rate_change_pct,
        "before_p95_latency": before_vals.before_p95_latency,
        "after_p95_latency": after_vals.after_p95_latency,
        "latency_change": latency_change_pct,
        "is_regression": len(regression_reasons) > 0,
        "regression_reasons": regression_reasons,
    }, None


def main():
    print("=" * 60)
    print("GOLD LAYER: Deploy Regression Analysis")
    print("=" * 60)

    # Check if Silver exists
    silver_delta_log = os.path.join(SILVER_PATH, "_delta_log")
    if not os.path.exists(silver_delta_log):
        print(f"\n❌ Silver table not found at {SILVER_PATH}")
        print("   Make sure Bronze/Silver streaming is running and has written data.")
        print("   Run: docker compose up -d && ./scripts/run-producers.sh")
        print("   Wait 3-5 minutes, then try again.")
        sys.exit(1)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # Load Silver metrics
    print(f"\n📊 Loading Silver metrics from {SILVER_PATH}...")
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    silver_count = silver_df.count()
    print(f"   Found {silver_count} rows")

    if silver_count == 0:
        print("❌ Silver table is empty. Wait for more data.")
        spark.stop()
        sys.exit(1)

    # Show Silver time range
    time_range = silver_df.agg(
        spark_min("window_end").alias("earliest"),
        spark_max("window_end").alias("latest")
    ).collect()[0]
    print(f"   Time range: {time_range.earliest} to {time_range.latest}")

    # Get unique services
    services = [row.service for row in silver_df.select("service").distinct().collect()]
    print(f"   Services: {', '.join(services)}")

    # For demo: simulate deploy events based on Silver data midpoint
    # In production, you'd read actual deploy events from Kafka or a table
    print("\n🚀 Simulating deploy analysis...")
    print("   (In production, deploy events would come from Kafka)")

    # Pick a time in the middle of Silver data for demo
    mid_time = time_range.earliest + (time_range.latest - time_range.earliest) / 2

    results = []
    for service in services:
        for region in ["us-east-1"]:
            print(f"\n   Analyzing: {service} / {region} @ {mid_time}")

            result, error = analyze_deploy(spark, silver_df, mid_time, service, region)

            if error:
                print(f"   ⏭️  Skipped: {error}")
                continue

            is_reg = "🔴 REGRESSION" if result["is_regression"] else "🟢 OK"
            print(f"   {is_reg}")
            err_change = result.get('error_rate_change') or 0
            lat_change = result.get('latency_change') or 0
            print(f"      Error rate: {result['before_error_rate']:.4f} → {result['after_error_rate']:.4f} ({err_change:+.1f}%)")
            print(f"      P95 latency: {result['before_p95_latency']:.0f}ms → {result['after_p95_latency']:.0f}ms ({lat_change:+.1f}%)")

            results.append({
                "deploy_id": f"demo-{service}-{region}",
                "service": service,
                "region": region,
                "deploy_time": mid_time,
                "analyzed_at": datetime.utcnow(),
                **result
            })

    # Save results
    if results:
        print(f"\n💾 Saving {len(results)} analysis results to {GOLD_PATH}...")
        from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, BooleanType, ArrayType

        schema = StructType([
            StructField("deploy_id", StringType(), False),
            StructField("service", StringType(), False),
            StructField("region", StringType(), False),
            StructField("deploy_time", TimestampType(), False),
            StructField("analyzed_at", TimestampType(), False),
            StructField("before_error_rate", DoubleType(), True),
            StructField("after_error_rate", DoubleType(), True),
            StructField("error_rate_change", DoubleType(), True),
            StructField("before_p95_latency", DoubleType(), True),
            StructField("after_p95_latency", DoubleType(), True),
            StructField("latency_change", DoubleType(), True),
            StructField("is_regression", BooleanType(), False),
            StructField("regression_reasons", ArrayType(StringType()), False),
        ])

        result_df = spark.createDataFrame(results, schema=schema)

        # Create or append to Gold table
        os.makedirs(os.path.dirname(GOLD_PATH) or ".", exist_ok=True)
        if not DeltaTable.isDeltaTable(spark, GOLD_PATH):
            result_df.write.format("delta").mode("overwrite").save(GOLD_PATH)
        else:
            result_df.write.format("delta").mode("append").save(GOLD_PATH)

        print(f"   ✅ Saved to {GOLD_PATH}")

    print("\n" + "=" * 60)
    print("ANALYSIS COMPLETE")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()

