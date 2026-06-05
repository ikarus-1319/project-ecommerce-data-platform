import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

# Use the mounted project folder inside the Airflow container.
PROJECT_ROOT = "/opt/project"
BATCH_SCRIPT_DIR = os.path.join(PROJECT_ROOT, "ingestion", "batch")

# Setup DAG - runs only once to initialize the Postgres schema.
with DAG(
    dag_id="book_pipeline_setup",
    description="One-time setup DAG to create Postgres schema for book analytics.",
    schedule_interval=None,  # Manual trigger only
    start_date=datetime(2026, 5, 30),
    catchup=False,
    tags=["book_pipeline", "setup"],
) as dag:

    postgres_create_schema = BashOperator(
        task_id="postgres_create_schema",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Creating Postgres schema' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'postgres', 'gold_to_sql.py')} --create-schema"
        ),
    )
