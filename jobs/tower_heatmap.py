#!/usr/bin/env python3
"""
Job: tower_utilization_heatmap
Calculates number of calls per tower for each hour of the day.
"""

import sys
import os
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_manifest(job_name, run_id, input_path, output_path,
                    input_count, output_count, status="SUCCESS"):
    return {
        "job_name": job_name,
        "run_id": run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": input_count,
        "output_record_count": output_count,
        "status": status,
    }


def main():
    if len(sys.argv) < 3:
        print("Usage: tower_heatmap.py <input_path> <run_id>")
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    job_name = "tower_utilization_heatmap"
    output_base = os.environ.get("OUTPUT_BASE_PATH", "/output")
    output_path = f"{output_base}/tower_utilization_heatmap/{run_id}"

    spark = (
        SparkSession.builder
        .appName(f"{job_name}_{run_id}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    status = "SUCCESS"
    input_count = 0
    output_count = 0

    try:
        # ── Read CDR data ──────────────────────────────────────────────────────
        df = spark.read.csv(input_path, header=True, inferSchema=True)
        input_count = df.count()

        # ── Extract hour from timestamp, aggregate by (tower_id, hour) ───────
        result = (
            df.withColumn(
                "hour_of_day",
                F.hour(F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss"))
            )
            .groupBy("tower_id", "hour_of_day")
            .agg(F.count("*").alias("call_count"))
            .orderBy("tower_id", "hour_of_day")
        )

        output_count = result.count()

        # ── Write output ────────────────────────────────────────────────────
        os.makedirs(output_path, exist_ok=True)
        result.coalesce(1).write.mode("overwrite").csv(
            output_path + "/data", header=True
        )

    except Exception as exc:
        status = "FAILURE"
        print(f"ERROR in {job_name}: {exc}", file=sys.stderr)
        raise
    finally:
        manifest = create_manifest(
            job_name, run_id, input_path, output_path,
            input_count, output_count, status
        )
        os.makedirs(output_path, exist_ok=True)
        manifest_path = os.path.join(output_path, "_MANIFEST.json")
        with open(manifest_path, "w") as f:
            json.dump(manifest, f, indent=2)
        print(f"Manifest written to {manifest_path}")

    spark.stop()
    print(f"Job '{job_name}' completed. Status: {status}")


if __name__ == "__main__":
    main()
