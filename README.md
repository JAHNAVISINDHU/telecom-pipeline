# Telecom CDR Analytics Pipeline

A production-grade, distributed batch analytics pipeline engineered to process millions of Call Detail Records (CDRs) at scale. This project demonstrates end-to-end data engineering practices—combining **Apache Spark** for heavy-duty processing, **Apache Airflow** for workflow orchestration, and **Hadoop HDFS** for scalable storage, all containerized via **Docker Compose**.

---

## 🏗️ System Architecture

The ecosystem runs entirely within containerized networks, isolating the components while exposing dedicated interfaces for monitoring and administration.

```
┌─────────────────────────────────────────────────────────────────┐
│                        Docker Compose                           │
│                                                                 │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────┐   │
│  │ data-generator│   │   namenode   │    │    datanode      │   │
│  │ (Python 3.11) │   │ (Hadoop 3.2) │    │  (Hadoop 3.2)    │   │
│  │ generates 2M+ │   │  HDFS UI     │    │  data storage    │   │
│  │ CDR records   │   │  :9870       │    │                  │   │
│  └──────┬───────┘    └──────┬───────┘    └──────────────────┘   │
│         │                   │                                   │
│         │            ┌──────▼───────┐    ┌──────────────────┐   │
│         │            │ spark-master │────│  spark-worker    │   │
│         │            │  Spark 3.5   │    │   2G / 2 cores   │   │
│         │            │  :7077,:8081 │    │                  │   │
│         │            └──────────────┘    └──────────────────┘   │
│         │                                                       │
│  ┌──────▼───────────────────────────────────────────────────┐   │
│  │          Apache Airflow 2.8.0 (:8080)                    │   │
│  │  ┌────────────────┐  ┌───────────────────────────────┐   │   │
│  │  │ airflow-init   │  │ airflow-webserver             │   │   │
│  │  │ (DB + user)    │  │ airflow-scheduler             │   │   │
│  │  └────────────────┘  └───────────────────────────────┘   │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘

```

---

## 📊 Analytics Jobs & DAGs

The pipeline orchestrates four distinct Spark analytical tasks via individual Airflow Directed Acyclic Graphs (DAGs):

| Query Name | DAG ID | Analytics Description |
| --- | --- | --- |
| **Top Callers** | `top_callers_by_spend_dag` | Aggregates and ranks the top 100 callers by total charge amount. |
| **Tower Heatmap** | `tower_utilization_heatmap_dag` | Tracks high-density networks by measuring call volumes per cell tower per hour. |
| **Anomalous Calls** | `anomalous_call_detection_dag` | Flags suspicious activity using statistical filtering (Calls $> 3\sigma$ from user mean). |
| **Revenue Recon** | `revenue_reconciliation_dag` | Computes system-wide total revenue for financial auditing. |

---

## ⚡ Quick Start

### Prerequisites

* **Docker Desktop** (Allocated with 4 GB+ RAM recommended)
* **Docker Compose** v2+
* ~5 GB free disk space

### Step 1: Clone the Repository

Begin by cloning the project repository locally:

```bash
git clone https://github.com/JAHNAVISINDHU/telecom-pipeline.git
cd telecom-pipeline

```

### Step 2: Spin Up the Infrastructure

Build the custom images and start the distributed services in the background:

```bash
docker-compose up --build -d

```

> **What happens here?**
> 1. Builds an optimized Airflow image complete with Java & Spark clients.
> 2. Launches 8 core distributed containers.
> 3. Triggers the data generator to spin up ~2.1M synthetic CDR records (~2-3 minutes).
> 4. Bootstrap initializes the Airflow Metadata Database.
> 
> 

### Step 3: Verify Cluster Health

Before running jobs, verify that all cluster nodes and services are healthy:

```bash
docker-compose ps

```

*Allow approximately 3–5 minutes for all environments to settle into a `healthy` or `running` state.*

### Step 4: Execute a Pipeline Job

You can trigger any of the Spark analytical pipelines via the provided execution script:

```bash
# Grant execution permissions
chmod +x run_pipeline.sh

# Run Top Callers pipeline
./run_pipeline.sh top_callers

```

*Alternative job arguments:*

```bash
./run_pipeline.sh tower_heatmap
./run_pipeline.sh anomalous_calls
./run_pipeline.sh revenue_recon

```

### Step 5: Verify Deliverables

Check the status of your runs and output directories using the validation script:

```bash
chmod +x verify_pipeline.sh

# Verify a single job output
./verify_pipeline.sh top_callers

# Verify all jobs at once
./verify_pipeline.sh all

```

---

## 🌐 Service Web Interfaces

Once the environment is running, you can monitor the internal clusters using your browser:

| Service | Local URL | Default Credentials |
| --- | --- | --- |
| **Airflow Portal** | [http://localhost:8080](https://www.google.com/search?q=http://localhost:8080) | `admin` / `admin` |
| **Spark Master Panel** | [http://localhost:8081](https://www.google.com/search?q=http://localhost:8081) | *No Authentication* |
| **Hadoop Namenode HDFS** | [http://localhost:9870](https://www.google.com/search?q=http://localhost:9870) | *No Authentication* |

---

## 📂 Output Directory Schema

Processed records are structured deterministically with standard temporal partitioning paths:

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
        ├── total_revenue.txt        # Single aggregated float value
        └── _MANIFEST.json

```

### 📄 Metadata Manifest Schema

Every successfully finished pipeline emits a `_MANIFEST.json` alongside data outputs to guarantee auditability:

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

---

## 🛠️ Data Profile & Specifications

The pipeline ingests raw `cdr_data.csv` comprised of **2.1 Million+ records** mapped to the following explicit schema:

| Column | Type | Description |
| --- | --- | --- |
| `caller_id` | String | Unique calling party identifier |
| `receiver_id` | String | Unique receiving party identifier |
| `duration_sec` | Integer | Connection time elapsed (seconds) |
| `tower_id` | String | Associated cell-tower index (`TWR_0001`–`TWR_0200`) |
| `timestamp` | String | ISO 8601 standardized date-time marker |
| `call_type` | String | Telemetry classification (`VOICE`, `SMS`, or `DATA`) |
| `charge_amount` | Float | Billing amount generated by the activity |

> ⚠️ **Data Skew Warning**: To simulate standard production anomalies, the dataset purposefully contains heavy data skewing. User ID `WHALE_USER_000001` owns $\approx 220,000$ transactional records ($\approx 10.5\%$ of the entire payload volume).

---

## 🔍 Troubleshooting & Verification

##### Airflow Webserver takes too long to respond:

Stream container logs to trace internal gunicorn worker processes:

```bash
docker logs airflow-webserver --tail 50

```

*Wait for the `Serving on [http://0.0.0.0:8080](http://0.0.0.0:8080)` confirmation event before refreshing.*

##### Spark processing execution halts or encounters errors:

Investigate the Scheduler log files for deeper Stacktrace analysis:

```bash
docker logs airflow-scheduler --tail 100

```

##### Assert data generator volume:

To guarantee that files populated completely during build-up:

```bash
docker exec data-generator wc -l /data/cdr_data.csv
# Expected Output: 2100001 (2M data lines + 1 header row)

```

##### Audit engineered Data Skew profile:

```bash
docker exec data-generator grep -c "WHALE_USER_000001" /data/cdr_data.csv
# Expected Output: ~220000

```

##### Comprehensive System Reset:

Should you need to clear down states, flush volumes, and begin with clean storage mappings:

```bash
docker-compose down -v
rm -rf output/*/
docker-compose up --build -d

```
