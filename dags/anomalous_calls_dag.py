"""DAG: anomalous_call_detection_dag"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "telecom-pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

def get_run_id(**context):
    conf = context["dag_run"].conf or {}
    return conf.get("run_id", context["ts_nodash"])

with DAG(
    dag_id="anomalous_call_detection_dag",
    default_args=default_args,
    description="Detect calls exceeding 3 sigma from user mean",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["telecom","anomaly"],
) as dag:

    get_run_id_task = PythonOperator(
        task_id="get_run_id",
        python_callable=get_run_id,
    )

    submit_spark_job = BashOperator(
        task_id="submit_spark_job",
        bash_command="""
set -e
RUN_ID="{{ task_instance.xcom_pull(task_ids=\'get_run_id\') }}"
SPARK_SUBMIT=$(python3 -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), \'bin\', \'spark-submit\'))")
echo "Using spark-submit: $SPARK_SUBMIT"
echo "RUN_ID: $RUN_ID"

$SPARK_SUBMIT \\
  --master spark://spark-master:7077 \\
  --deploy-mode client \\
  --name "anomalous_call_detection_dag_${RUN_ID}" \\
  --conf spark.executor.memory=2g \\
  --conf spark.sql.shuffle.partitions=50 \\
  /opt/airflow/jobs/anomalous_calls.py \\
  /data/cdr_data.csv "${RUN_ID}"

echo "DONE. Output: /output/anomalous_call_detection/${RUN_ID}"
""",
    )

    get_run_id_task >> submit_spark_job
