import argparse
import os
import re
import sys
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import DataFrame, SparkSession

from ingestion.batch.postgres.db_config import (
    POSTGRES_DRIVER,
    POSTGRES_PASSWORD,
    POSTGRES_SCHEMA,
    POSTGRES_URL,
    POSTGRES_USER,
)


DEFAULT_GOLD_PATH = PROJECT_ROOT / "data" / "gold"


def create_spark_session() -> SparkSession:
    return SparkSession.builder.appName("GoldToPostgresLoad").getOrCreate()


def read_parquet_path(spark: SparkSession, path: str, ingest_date: Optional[str] = None) -> DataFrame:
    if ingest_date:
        path = os.path.join(path, f"ingest_date={ingest_date}")

    if not os.path.exists(path):
        raise FileNotFoundError(f"Gold parquet path not found: {path}")

    return spark.read.parquet(path)


def parse_jdbc_url(jdbc_url: str) -> dict[str, str]:
    cleaned = re.sub(r"^jdbc:", "", jdbc_url)
    parsed = re.match(
        r"postgresql://(?P<host>[^:/]+)(:(?P<port>\d+))?/(?P<database>[^?]+)",
        cleaned,
    )
    if not parsed:
        raise ValueError(f"Unable to parse JDBC URL: {jdbc_url}")
    return {
        "host": parsed.group("host"),
        "port": parsed.group("port") or "5432",
        "database": parsed.group("database"),
    }


def ensure_postgres_schema(postgres_url: str, user: str, password: str, schema: str) -> None:
    if schema == "public":
        print("Using public schema; no schema creation needed.")
        return

    try:
        import psycopg2 as pg
    except ImportError:
        raise ImportError("psycopg2 is required to create Postgres schema.")

    connection_info = parse_jdbc_url(postgres_url)
    conn = pg.connect(
        host=connection_info["host"],
        port=connection_info["port"],
        dbname=connection_info["database"],
        user=user,
        password=password,
    )
    conn.autocommit = True
    with conn.cursor() as cursor:
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
    conn.close()
    print(f"Ensured Postgres schema exists: {schema}")


def write_to_postgres(
    df: DataFrame,
    schema: str,
    table_name: str,
    postgres_url: str,
    postgres_user: str,
    postgres_password: str,
    postgres_driver: str,
) -> None:
    dbtable = f"{schema}.{table_name}"
    print(f"Writing DataFrame to Postgres table: {dbtable}")
    (
        df.write.format("jdbc")
        .option("url", postgres_url)
        .option("dbtable", dbtable)
        .option("user", postgres_user)
        .option("password", postgres_password)
        .option("driver", postgres_driver)
        .mode("overwrite")
        .save()
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load Gold parquet data into PostgreSQL."
    )
    parser.add_argument(
        "--ingest-date",
        default=None,
        help="Date partition to process (YYYY-MM-DD). If omitted, process all available gold data.",
    )
    parser.add_argument(
        "--gold-path",
        default=str(DEFAULT_GOLD_PATH),
        help="Root path to gold parquet data.",
    )
    parser.add_argument(
        "--create-schema",
        action="store_true",
        help="Create the target Postgres schema before loading data.",
    )
    parser.add_argument(
        "--load-data",
        action="store_true",
        help="Load gold parquet data into Postgres.",
    )
    parser.add_argument(
        "--postgres-url",
        default=None,
        help="JDBC URL for PostgreSQL.",
    )
    parser.add_argument(
        "--postgres-user",
        default=None,
        help="Postgres user.",
    )
    parser.add_argument(
        "--postgres-password",
        default=None,
        help="Postgres password.",
    )
    parser.add_argument(
        "--postgres-schema",
        default=None,
        help="Postgres schema to write into.",
    )
    parser.add_argument(
        "--postgres-driver",
        default=None,
        help="JDBC driver class.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    postgres_url = args.postgres_url or POSTGRES_URL
    postgres_user = args.postgres_user or POSTGRES_USER
    postgres_password = args.postgres_password or POSTGRES_PASSWORD
    postgres_schema = args.postgres_schema or POSTGRES_SCHEMA
    postgres_driver = args.postgres_driver or POSTGRES_DRIVER

    do_schema = args.create_schema or not args.load_data
    do_load = args.load_data or not args.create_schema

    if do_schema:
        ensure_postgres_schema(postgres_url, postgres_user, postgres_password, postgres_schema)

    if do_load:
        spark = create_spark_session()
        try:
            paths = {
                "dim_book": os.path.join(args.gold_path, "dimensions", "dim_book"),
                "dim_category": os.path.join(args.gold_path, "dimensions", "dim_category"),
                "fact_book_daily": os.path.join(args.gold_path, "facts", "fact_book_daily"),
                "category_summary": os.path.join(args.gold_path, "analytics", "category_summary"),
                "rating_summary": os.path.join(args.gold_path, "analytics", "rating_summary"),
                "inventory_summary": os.path.join(args.gold_path, "analytics", "inventory_summary"),
            }

            print(f"Reading Gold parquet data from: {args.gold_path} (ingest_date={args.ingest_date})")
            dim_book = read_parquet_path(spark, paths["dim_book"], args.ingest_date)
            dim_category = read_parquet_path(spark, paths["dim_category"])
            fact_book_daily = read_parquet_path(spark, paths["fact_book_daily"], args.ingest_date)
            category_summary = read_parquet_path(spark, paths["category_summary"], args.ingest_date)
            rating_summary = read_parquet_path(spark, paths["rating_summary"], args.ingest_date)
            inventory_summary = read_parquet_path(spark, paths["inventory_summary"], args.ingest_date)

            write_to_postgres(
                dim_book,
                postgres_schema,
                "dim_book",
                postgres_url,
                postgres_user,
                postgres_password,
                postgres_driver,
            )
            write_to_postgres(
                dim_category,
                postgres_schema,
                "dim_category",
                postgres_url,
                postgres_user,
                postgres_password,
                postgres_driver,
            )
            write_to_postgres(
                fact_book_daily,
                postgres_schema,
                "fact_book_daily",
                postgres_url,
                postgres_user,
                postgres_password,
                postgres_driver,
            )
            write_to_postgres(
                category_summary,
                postgres_schema,
                "fact_category_daily",
                postgres_url,
                postgres_user,
                postgres_password,
                postgres_driver,
            )
            write_to_postgres(
                rating_summary,
                postgres_schema,
                "fact_rating_distribution",
                postgres_url,
                postgres_user,
                postgres_password,
                postgres_driver,
            )
            write_to_postgres(
                inventory_summary,
                postgres_schema,
                "fact_inventory_health",
                postgres_url,
                postgres_user,
                postgres_password,
                postgres_driver,
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
