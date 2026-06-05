# import os
# from datetime import datetime, timedelta

# from airflow import DAG
# from airflow.operators.bash import BashOperator

# # Use the mounted project folder inside the Airflow container.
# PROJECT_ROOT = "/opt/project"
# BATCH_SCRIPT_DIR = os.path.join(PROJECT_ROOT, "ingestion", "batch")

# # Default retry and scheduling settings for the DAG.
# default_args = {
#     "owner": "airflow",
#     "depends_on_past": False,
#     "retries": 2,
#     "retry_delay": timedelta(minutes=10),
#     "email_on_failure": False,
#     "email_on_retry": False,
# }

# with DAG(
#     dag_id="book_pipeline",
#     default_args=default_args,
#     description="Orchestrates the book ingestion batch pipeline: crawl -> bronze_to_silver -> silver_to_gold.",
#     schedule_interval=timedelta(days=1),
#     start_date=datetime(2026, 5, 30),
#     catchup=False,
#     max_active_runs=1,
#     tags=["book_pipeline", "batch", "medallion"],
# ) as dag:

#     # Task 1: Crawl raw book data and persist it to Bronze.
#     crawl_books = BashOperator(
#         task_id="crawl_books",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Starting crawl_books task for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'crawl', 'crawl_books.py')} --ingest-date {{{{ ds }}}}"
#         ),
#     )

#     # Task 1.5: Validate Bronze raw files after crawl.
#     validate_bronze = BashOperator(
#         task_id="validate_bronze",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Validating bronze data for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'quality', 'validate_data.py')} --stage bronze --ingest-date {{{{ ds }}}}"
#         ),
#     )

#     # Task 2: Transform Bronze data to Silver using the execution date as ingest-date.
#     bronze_to_silver = BashOperator(
#         task_id="bronze_to_silver",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Starting bronze_to_silver task for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'transform', 'bronze_to_silver.py')} --ingest-date {{{{ ds }}}}"
#         ),
#     )

#     # Task 2.5: Validate Silver output before Gold transformation.
#     validate_silver = BashOperator(
#         task_id="validate_silver",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Validating silver data for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'quality', 'validate_data.py')} --stage silver --ingest-date {{{{ ds }}}}"
#         ),
#     )

#     # Task 3: Transform Silver data to Gold parquet analytics.
#     silver_to_gold = BashOperator(
#         task_id="silver_to_gold",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Starting silver_to_gold task for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'transform', 'silver_to_gold.py')} --ingest-date {{{{ ds }}}}"
#         ),
#     )

#     # Task 3.5: Validate Gold analytics output.
#     validate_gold = BashOperator(
#         task_id="validate_gold",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Validating gold data for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'quality', 'validate_data.py')} --stage gold --ingest-date {{{{ ds }}}}"
#         ),
#     )

#     postgres_load = BashOperator(
#         task_id="postgres_load",
#         bash_command=(
#             f"cd {PROJECT_ROOT} && "
#             f"echo 'Loading gold data to Postgres for {{{{ ds }}}}' && "
#             f"python {os.path.join(BATCH_SCRIPT_DIR, 'postgres', 'gold_to_sql.py')} --ingest-date {{{{ ds }}}} --load-data"
#         ),
#     )

#     crawl_books >> validate_bronze >> bronze_to_silver >> validate_silver >> silver_to_gold >> validate_gold >> postgres_load


import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Use the mounted project folder inside the Airflow container.
PROJECT_ROOT = "/opt/project"
BATCH_SCRIPT_DIR = os.path.join(PROJECT_ROOT, "ingestion", "batch")

# Toggle Postgres loading
ENABLE_POSTGRES_LOAD = False

# Default retry and scheduling settings for the DAG.
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="book_pipeline",
    default_args=default_args,
    description="Orchestrates the book ingestion batch pipeline: crawl -> bronze_to_silver -> silver_to_gold.",
    schedule_interval=timedelta(days=1),
    start_date=datetime(2026, 5, 30),
    catchup=False,
    max_active_runs=1,
    tags=["book_pipeline", "batch", "medallion"],
) as dag:

    crawl_books = BashOperator(
        task_id="crawl_books",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Starting crawl_books task for {{{{ ds }}}}' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'crawl', 'crawl_books.py')} --ingest-date {{{{ ds }}}}"
        ),
    )

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Validating bronze data for {{{{ ds }}}}' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'quality', 'validate_data.py')} --stage bronze --ingest-date {{{{ ds }}}}"
        ),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Starting bronze_to_silver task for {{{{ ds }}}}' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'transform', 'bronze_to_silver.py')} --ingest-date {{{{ ds }}}}"
        ),
    )

    validate_silver = BashOperator(
        task_id="validate_silver",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Validating silver data for {{{{ ds }}}}' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'quality', 'validate_data.py')} --stage silver --ingest-date {{{{ ds }}}}"
        ),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Starting silver_to_gold task for {{{{ ds }}}}' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'transform', 'silver_to_gold.py')} --ingest-date {{{{ ds }}}}"
        ),
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"echo 'Validating gold data for {{{{ ds }}}}' && "
            f"python {os.path.join(BATCH_SCRIPT_DIR, 'quality', 'validate_data.py')} --stage gold --ingest-date {{{{ ds }}}}"
        ),
    )

    if ENABLE_POSTGRES_LOAD:
        postgres_load = BashOperator(
            task_id="postgres_load",
            bash_command=(
                f"cd {PROJECT_ROOT} && "
                f"echo 'Loading gold data to Postgres for {{{{ ds }}}}' && "
                f"python {os.path.join(BATCH_SCRIPT_DIR, 'postgres', 'gold_to_sql.py')} --ingest-date {{{{ ds }}}} --load-data"
            ),
        )

    pipeline = (
        crawl_books
        >> validate_bronze
        >> bronze_to_silver
        >> validate_silver
        >> silver_to_gold
        >> validate_gold
    )

    if ENABLE_POSTGRES_LOAD:
        pipeline >> postgres_load