#!/usr/bin/env python3
"""
Prometheus Metrics Exporter for Silver Delta Table

Reads the Silver Delta table and exposes metrics for Prometheus scraping.
Refreshes metrics every REFRESH_SECONDS from the latest window per (service, region).
"""

import os
import time
import threading
from datetime import datetime, timedelta

from deltalake import DeltaTable
import pandas as pd
from prometheus_client import start_http_server, Gauge, Info

# Configuration from environment
SILVER_PATH = os.getenv("SILVER_PATH", "/data/silver/service_metrics")
REFRESH_SECONDS = int(os.getenv("REFRESH_SECONDS", "15"))
LOOKBACK_MINUTES = int(os.getenv("LOOKBACK_MINUTES", "30"))
EXPORTER_PORT = int(os.getenv("EXPORTER_PORT", "8000"))

# Prometheus Gauges with labels
g_request_count = Gauge(
    "srp_request_count",
    "Total request count in the window",
    ["service", "region"]
)
g_error_count = Gauge(
    "srp_error_count",
    "Total error count in the window",
    ["service", "region"]
)
g_error_rate = Gauge(
    "srp_error_rate",
    "Error rate (0-1) in the window",
    ["service", "region"]
)
g_avg_latency_ms = Gauge(
    "srp_avg_latency_ms",
    "Average latency in milliseconds",
    ["service", "region"]
)
g_p95_latency_ms = Gauge(
    "srp_p95_latency_ms",
    "P95 latency in milliseconds",
    ["service", "region"]
)
g_window_end_timestamp = Gauge(
    "srp_window_end_timestamp",
    "Unix timestamp of the window end",
    ["service", "region"]
)
g_exporter_last_refresh = Gauge(
    "srp_exporter_last_refresh_timestamp",
    "Unix timestamp of the last successful refresh"
)
g_exporter_refresh_errors = Gauge(
    "srp_exporter_refresh_errors_total",
    "Total number of refresh errors"
)

# Track errors
refresh_error_count = 0

def refresh_metrics():
    """Read Silver Delta table and update Prometheus gauges."""
    global refresh_error_count
    try:
        # Check if Delta table exists
        if not os.path.exists(os.path.join(SILVER_PATH, "_delta_log")):
            print(f"[EXPORTER] Silver table not ready at {SILVER_PATH}, waiting...")
            return
        # Load Delta table
        dt = DeltaTable(SILVER_PATH)
        df = dt.to_pandas()
        if df.empty:
            print("[EXPORTER] Silver table is empty, waiting for data...")
            return
        # Filter to recent windows only (last LOOKBACK_MINUTES)
        # Use timezone-aware UTC datetime for comparison
        now = datetime.now(tz=pd.Timestamp.now().tz or None)
        # Convert window_end to timezone-naive for comparison if needed
        if df["window_end"].dt.tz is not None:
            df["window_end"] = df["window_end"].dt.tz_localize(None)
        cutoff = datetime.utcnow() - timedelta(minutes=LOOKBACK_MINUTES)
        df = df[df["window_end"] >= cutoff]
        if df.empty:
            print(f"[EXPORTER] No windows in last {LOOKBACK_MINUTES} minutes")
            return
        # For each (service, region), get the latest window
        df = df.sort_values("window_end", ascending=False)
        latest = df.drop_duplicates(subset=["service", "region"], keep="first")
        # Update gauges
        for _, row in latest.iterrows():
            service = row["service"]
            region = row["region"]
            labels = {"service": service, "region": region}
            g_request_count.labels(**labels).set(row["request_count"])
            g_error_count.labels(**labels).set(row["error_count"])
            g_error_rate.labels(**labels).set(row["error_rate"])
            g_avg_latency_ms.labels(**labels).set(row["avg_latency_ms"])
            g_p95_latency_ms.labels(**labels).set(row["p95_latency_ms"])
            # Convert window_end to unix timestamp
            window_end_ts = row["window_end"].timestamp()
            g_window_end_timestamp.labels(**labels).set(window_end_ts)
        g_exporter_last_refresh.set(time.time())
        print(f"[EXPORTER] Refreshed {len(latest)} metrics at {datetime.utcnow().isoformat()}")
    except Exception as e:
        refresh_error_count += 1
        g_exporter_refresh_errors.set(refresh_error_count)
        print(f"[EXPORTER] Error refreshing metrics: {e}")

def refresh_loop():
    """Background thread that refreshes metrics periodically."""
    while True:
        refresh_metrics()
        time.sleep(REFRESH_SECONDS)

def main():
    print(f"[EXPORTER] Starting Prometheus exporter on port {EXPORTER_PORT}")
    print(f"[EXPORTER] Reading Silver from: {SILVER_PATH}")
    print(f"[EXPORTER] Refresh interval: {REFRESH_SECONDS}s, Lookback: {LOOKBACK_MINUTES}min")
    # Start Prometheus HTTP server
    start_http_server(EXPORTER_PORT)
    print(f"[EXPORTER] Metrics available at http://0.0.0.0:{EXPORTER_PORT}/metrics")
    # Start background refresh thread
    refresh_thread = threading.Thread(target=refresh_loop, daemon=True)
    refresh_thread.start()
    # Keep main thread alive
    while True:
        time.sleep(60)

if __name__ == "__main__":
    main()

