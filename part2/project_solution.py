"""Крок 4. Airflow DAG, який послідовно запускає три Spark jobs."""
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

JOBS_DIR = Path(__file__).resolve().parent

with DAG(
    dag_id="koshelenko_project_solution",
    start_date=datetime(2024, 8, 4),
    schedule=None,
    catchup=False,
    tags=["koshelenko"],
) as dag:
    landing_to_bronze, bronze_to_silver, silver_to_gold = [
        SparkSubmitOperator(
            task_id=job,
            application=str(JOBS_DIR / f"{job}.py"),
            conn_id="spark-default",
            verbose=1,
        )
        for job in ("landing_to_bronze", "bronze_to_silver", "silver_to_gold")
    ]

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
