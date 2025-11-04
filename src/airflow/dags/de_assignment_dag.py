"""
Airflow DAG for DE Assignment ETL pipeline.
Runs daily and processes impressions and events data.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2021, 7, 21),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'de_assignment_etl',
    default_args=default_args,
    description='ETL pipeline for processing impressions and events data',
    schedule_interval='@daily',  # Daily schedule
    catchup=True,  # Enable backfill for historical data
    max_active_runs=1,
    tags=['etl', 'spark', 'data_engineering'],
)

# Define paths (adjust based on your Docker setup)
DATA_DIR = "/data"
OUTPUT_DIR = "/output"
SPARK_APP_PATH = "/opt/airflow/src/etl/main.py"
SPARK_MASTER = "spark://spark-master:7077"

# Bash operator to run the ETL pipeline using spark-submit
spark_etl_task = BashOperator(
    task_id='run_etl_pipeline',
    bash_command=f"""
    export PYTHONPATH=/opt/airflow/src:$PYTHONPATH && \
    spark-submit \
        --master {SPARK_MASTER} \
        --deploy-mode client \
        --conf spark.sql.adaptive.enabled=true \
        --conf spark.sql.adaptive.coalescePartitions.enabled=true \
        {SPARK_APP_PATH} \
        --input-dir {DATA_DIR} \
        --output-dir {OUTPUT_DIR} \
        --process-date {{ ds }}
    """,
    dag=dag,
)

# Set task dependencies
spark_etl_task
