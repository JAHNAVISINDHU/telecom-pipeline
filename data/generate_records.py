#!/usr/bin/env python3
"""
CDR (Call Detail Record) Data Generator
Generates 2M+ records with a 'whale caller' for data skew simulation.
"""

import csv
import random
import os
from datetime import datetime, timedelta

OUTPUT_PATH = "/data/cdr_data.csv"
TOTAL_RECORDS = 2_100_000
WHALE_RECORDS = 220_000          # ~10.5% — satisfies >=10% skew requirement
NORMAL_RECORDS = TOTAL_RECORDS - WHALE_RECORDS

WHALE_CALLER_ID = "WHALE_USER_000001"

CALL_TYPES = ["VOICE", "SMS", "DATA"]
CALL_TYPE_WEIGHTS = [0.6, 0.25, 0.15]

NUM_TOWERS = 200
NUM_NORMAL_CALLERS = 50_000
NUM_RECEIVERS = 80_000

CHARGE_RATES = {
    "VOICE": (0.01, 2.50),   # per second — multiplied by duration
    "SMS":   (0.05, 0.15),
    "DATA":  (0.001, 0.05),
}

BASE_TIME = datetime(2024, 1, 1, 0, 0, 0)
TIME_RANGE_DAYS = 30


def random_timestamp() -> str:
    delta = timedelta(
        days=random.randint(0, TIME_RANGE_DAYS - 1),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59),
    )
    return (BASE_TIME + delta).strftime("%Y-%m-%dT%H:%M:%S")


def random_duration(call_type: str) -> int:
    if call_type == "VOICE":
        return random.randint(5, 3600)
    elif call_type == "SMS":
        return random.randint(1, 5)
    else:
        return random.randint(10, 7200)


def compute_charge(call_type: str, duration: int) -> float:
    low, high = CHARGE_RATES[call_type]
    if call_type == "VOICE":
        base = random.uniform(low, high) * duration
    else:
        base = random.uniform(low, high)
    return round(base, 4)


def generate_record(caller_id: str) -> list:
    call_type = random.choices(CALL_TYPES, weights=CALL_TYPE_WEIGHTS)[0]
    duration = random_duration(call_type)
    tower_id = f"TWR_{random.randint(1, NUM_TOWERS):04d}"
    receiver_id = f"USER_{random.randint(1, NUM_RECEIVERS):07d}"
    timestamp = random_timestamp()
    charge = compute_charge(call_type, duration)
    return [caller_id, receiver_id, duration, tower_id, timestamp, call_type, charge]


def main():
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)

    normal_callers = [f"USER_{i:07d}" for i in range(1, NUM_NORMAL_CALLERS + 1)]

    print(f"Generating {TOTAL_RECORDS:,} CDR records...")
    print(f"  Whale caller: {WHALE_CALLER_ID} ({WHALE_RECORDS:,} records)")
    print(f"  Normal records: {NORMAL_RECORDS:,}")

    written = 0
    with open(OUTPUT_PATH, "w", newline="") as f:
        writer = csv.writer(f)
        # Write header
        writer.writerow([
            "caller_id", "receiver_id", "duration_sec",
            "tower_id", "timestamp", "call_type", "charge_amount"
        ])

        # Generate whale caller records
        for _ in range(WHALE_RECORDS):
            writer.writerow(generate_record(WHALE_CALLER_ID))
            written += 1
            if written % 200_000 == 0:
                print(f"  Written {written:,} records...")

        # Generate normal caller records
        for _ in range(NORMAL_RECORDS):
            caller_id = random.choice(normal_callers)
            writer.writerow(generate_record(caller_id))
            written += 1
            if written % 200_000 == 0:
                print(f"  Written {written:,} records...")

    print(f"\nDone! Total records written: {written:,}")
    print(f"Output: {OUTPUT_PATH}")

    # Verify
    with open(OUTPUT_PATH) as f:
        line_count = sum(1 for _ in f) - 1  # subtract header
    print(f"Verification: {line_count:,} data rows confirmed.")


if __name__ == "__main__":
    main()
