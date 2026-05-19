# Telecom CDR Analytics Pipeline

A production-style batch analytics pipeline using Apache Spark, Airflow, and Hadoop HDFS to process Call Detail Records (CDRs) at scale.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Docker Compose                           │
│                                                                 │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────┐  │
│  │ data-generator│    │   namenode   │    │    datanode      │  │
│  │ (Python 3.11) │    │ (Hadoop 3.2) │    │  (Hadoop 3.2)   │  │
│  │ generates 2M+ │    │  HDFS UI     │    │  data storage   │  │
│  │ CDR records   │    │  :9870       │    │                 │  │
│  └──────┬───────┘    └──────┬───────┘    └──────────────────┘  │
│         │                   │                                   │
│         │            ┌──────▼───────┐    ┌──────────────────┐  │
│         │            │ spark-master  │────│  spark-worker   │  │
│         │            │  Spark 3.5   │    │   2G / 2 cores  │  │
│         │            │  :7077,:8081 │    │                 │  │
│         │            └──────────────┘    └──────────────────┘  │
│         │                                                       │
│  ┌──────▼───────────────────────────────────────────────────┐  │
│  │              Apache Airflow 2.8.0 (:8080)                │  │
│  │  ┌────────────────┐  ┌───────────────────────────────┐   │  │
│  │  │ airflow-init   │  │ airflow-webserver             │   │  │
│  │  │ (DB + user)    │  │ airflow-scheduler             │   │  │
│  │  └────────────────┘  └───────────────────────────────┘   │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

## Jobs

| Query Name | DAG ID | Description |
|---|---|---|
| `top_callers` | `top_callers_by_spend_dag` | Top 100 callers by total spend |
| `tower_heatmap` | `tower_utilization_heatmap_dag` | Calls per tower per hour |
| `anomalous_calls` | `anomalous_call_detection_dag` | Calls > 3σ from user mean |
| `revenue_recon` | `revenue_reconciliation_dag` | Total revenue sum |

## Quick Start

### Prerequisites
- Docker Desktop (4 GB+ RAM recommended)
- Docker Compose v2+
- ~5 GB free disk space

### Step 1: Start the Stack

```bash
cd telecom-pipeline
docker-compose up --build -d
```

This will:
1. Build the Airflow image (with Java + Spark client)
2. Start all 8 services
3. Generate 2.1M CDR records (~2-3 minutes)
4. Initialize Airflow database and create admin user

### Step 2: Wait for Healthy Status

```bash
# Watch container health
docker-compose ps

# All containers should show "healthy" or "running" within ~5 minutes
```

### Step 3: Run a Pipeline Job

```bash
chmod +x run_pipeline.sh
./run_pipeline.sh top_callers
```

Other options:
```bash
./run_pipeline.sh tower_heatmap
./run_pipeline.sh anomalous_calls
./run_pipeline.sh revenue_recon
```

### Step 4: Verify Output

```bash
chmod +x verify_pipeline.sh
./verify_pipeline.sh top_callers
# or verify all:
./verify_pipeline.sh all
```

## Service URLs

| Service | URL | Notes |
|---|---|---|
| Airflow UI | http://localhost:8080 | admin / admin |
| Spark Master UI | http://localhost:8081 | |
| Hadoop Namenode UI | http://localhost:9870 | |

## Output Structure

```
output/
├── top_callers_by_spend/
│   └── 20240115_143022/
│       ├── data/part-00000.csv      # 100 records: caller_id, total_spend
│       └── _MANIFEST.json
├── tower_utilization_heatmap/
│   └── 20240115_143022/
│       ├── data/part-00000.csv      # tower_id, hour_of_day, call_count
│       └── _MANIFEST.json
├── anomalous_call_detection/
│   └── 20240115_143022/
│       ├── data/part-*.csv          # caller_id, timestamp, duration, mean, stddev
│       └── _MANIFEST.json
└── revenue_reconciliation/
    └── 20240115_143022/
        ├── total_revenue.txt        # single float
        └── _MANIFEST.json
```

## Data Schema

The CDR dataset (`/data/cdr_data.csv`) contains 2.1M+ rows:

| Column | Type | Description |
|---|---|---|
| `caller_id` | String | Calling party ID |
| `receiver_id` | String | Receiving party ID |
| `duration_sec` | Integer | Call duration in seconds |
| `tower_id` | String | Cell tower ID (TWR_0001–TWR_0200) |
| `timestamp` | String | ISO 8601 call start time |
| `call_type` | String | VOICE, SMS, or DATA |
| `charge_amount` | Float | Amount charged |

**Data Skew**: `WHALE_USER_000001` accounts for 220,000 records (~10.5% of total).

## Manifest Schema

Each run produces `_MANIFEST.json`:

```json
{
  "job_name": "top_callers_by_spend",
  "run_id": "20240115_143022",
  "execution_timestamp_utc": "2024-01-15T14:30:22.123456+00:00",
  "input_path": "/data/cdr_data.csv",
  "output_path": "/output/top_callers_by_spend/20240115_143022",
  "input_record_count": 2100000,
  "output_record_count": 100,
  "status": "SUCCESS"
}
```

## Troubleshooting

**Airflow webserver slow to start:**
```bash
docker logs airflow-webserver --tail 50
# Wait for "Serving on http://0.0.0.0:8080"
```

**Spark job fails:**
```bash
docker logs airflow-scheduler --tail 100
```

**Check data was generated:**
```bash
docker exec data-generator wc -l /data/cdr_data.csv
# Expected: 2100001 (2M rows + 1 header)
```

**Reset everything:**
```bash
docker-compose down -v
rm -rf output/*/
docker-compose up --build -d
```

**Check whale caller skew:**
```bash
docker exec data-generator grep -c "WHALE_USER_000001" /data/cdr_data.csv
# Expected: ~220000
```
