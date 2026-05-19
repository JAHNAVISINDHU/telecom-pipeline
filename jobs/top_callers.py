#!/usr/bin/env python3
"""
Job: top_callers_by_spend
Identifies the top 100 callers by total spending from CDR data.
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
        print("Usage: top_callers.py <input_path> <run_id>")
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    job_name = "top_callers_by_spend"
    output_base = os.environ.get("OUTPUT_BASE_PATH", "/output")
    output_path = f"{output_base}/top_callers_by_spend/{run_id}"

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

        # ── Aggregate: sum charge_amount per caller ─────────────────────────
        result = (
            df.groupBy("caller_id")
              .agg(F.round(F.sum("charge_amount"), 4).alias("total_spend"))
              .orderBy(F.col("total_spend").desc())
              .limit(100)
        )

        output_count = result.count()

        # ── Write output as a single CSV ────────────────────────────────────
        os.makedirs(output_path, exist_ok=True)
        result.coalesce(1).write.mode("overwrite").csv(
            output_path + "/data", header=True
        )

    except Exception as exc:
        status = "FAILURE"
        print(f"ERROR in {job_name}: {exc}", file=sys.stderr)
        raise
    finally:
        # ── Write manifest ──────────────────────────────────────────────────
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
    print(f"Output: {output_path}")


if __name__ == "__main__":
    main()
