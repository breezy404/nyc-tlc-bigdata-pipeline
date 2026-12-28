from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/project"
SPARK_SUBMIT = (
    "/opt/spark/bin/spark-submit "
    "--conf spark.hadoop.fs.permissions.enabled=false "
)

default_args = {
    "owner": "zakariae",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="nyc_tlc_bigdata_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["nyc-tlc", "lakehouse", "mllib"],
) as dag:
    quality_gates = BashOperator(
        task_id="quality_gates",
        bash_command=f"cd {PROJECT_DIR} && {SPARK_SUBMIT} processing/quality_gates.py",
    )

    transform_lakehouse = BashOperator(
        task_id="transform_lakehouse",
        bash_command=f"cd {PROJECT_DIR} && {SPARK_SUBMIT} processing/transform_lakehouse.py",
    )

    mirror_minio = BashOperator(
        task_id="mirror_minio_gold",
        bash_command=(
            "docker exec tlc-minio mcli mirror --overwrite /tmp/clean local/clean && "
            "docker exec tlc-minio mcli mirror --overwrite /tmp/gold local/gold"
        ),
    )

    train_demand = BashOperator(
        task_id="train_mllib_demand",
        bash_command=f"cd {PROJECT_DIR} && {SPARK_SUBMIT} ml/train_demand.py",
    )

    quality_gates >> transform_lakehouse >> mirror_minio >> train_demand
