#!/usr/bin/env python3
"""
Job: anomalous_call_detection
Detects calls where duration > 3σ from the caller's mean.

Uses a custom partitioner (via repartition on caller_id) to ensure all records
for a given caller land on the same partition — enabling accurate per-user stats.
"""

import sys
import os
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)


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
        print("Usage: anomalous_calls.py <input_path> <run_id>")
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]

    job_name = "anomalous_call_detection"
    output_base = os.environ.get("OUTPUT_BASE_PATH", "/output")
    output_path = f"{output_base}/anomalous_call_detection/{run_id}"

    spark = (
        SparkSession.builder
        .appName(f"{job_name}_{run_id}")
        .config("spark.sql.shuffle.partitions", "50")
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

        # ── Custom Partitioner: repartition by caller_id hash ─────────────────
        # This is the Spark equivalent of a MapReduce custom partitioner.
        # All records for the same caller_id are co-located in the same partition,
        # enabling correct per-user window statistics without shuffle after groupBy.
        NUM_PARTITIONS = 50

        df_partitioned = df.repartition(NUM_PARTITIONS, F.col("caller_id"))

        # ── Per-user statistics via Window functions ────────────────────────────
        # Window spec: partition by caller_id (matches the custom partition layout)
        user_window = Window.partitionBy("caller_id")

        df_with_stats = df_partitioned.withColumn(
            "user_mean_duration", F.avg("duration_sec").over(user_window)
        ).withColumn(
            "user_stddev", F.stddev_pop("duration_sec").over(user_window)
        )

        # ── Filter anomalous calls: |duration - mean| > 3 * stddev ────────────
        anomalous = df_with_stats.filter(
            (F.col("user_stddev") > 0) &
            (F.abs(F.col("duration_sec") - F.col("user_mean_duration"))
             > (3 * F.col("user_stddev")))
        )

        # ── Select output schema ───────────────────────────────────────────────
        result = anomalous.select(
            F.col("caller_id"),
            F.col("timestamp").alias("call_timestamp"),
            F.col("duration_sec").cast(IntegerType()),
            F.round(F.col("user_mean_duration"), 4).alias("user_mean_duration"),
            F.round(F.col("user_stddev"), 4).alias("user_stddev"),
        ).orderBy("caller_id", "call_timestamp")

        output_count = result.count()

        # ── Write output ────────────────────────────────────────────────────
        os.makedirs(output_path, exist_ok=True)
        result.coalesce(4).write.mode("overwrite").csv(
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
    print(f"Anomalous records found: {output_count}")


if __name__ == "__main__":
    main()
