import argparse
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession

from ingestion.data_validators.rules import (
    validate_bronze_raw,
    validate_gold_analytics,
    validate_silver_parquet,
)

BRONZE_BASE_PATH = PROJECT_ROOT / "data" / "bronze"
SILVER_PATH = PROJECT_ROOT / "data" / "silver"
GOLD_PATH = PROJECT_ROOT / "data" / "gold"


def create_spark_session() -> SparkSession:
    return SparkSession.builder.appName("DataQualityValidation").getOrCreate()


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run Bronze / Silver / Gold data quality validation checks."
    )
    parser.add_argument(
        "--stage",
        choices=["bronze", "silver", "gold"],
        required=True,
        help="Validation stage to run.",
    )
    parser.add_argument(
        "--ingest-date",
        default=None,
        help="Date partition to validate (YYYY-MM-DD). If omitted, validate all data.",
    )
    parser.add_argument(
        "--bronze-base-path",
        default=str(BRONZE_BASE_PATH),
        help="Root path for bronze data.",
    )
    parser.add_argument(
        "--silver-path",
        default=str(SILVER_PATH),
        help="Root path for silver parquet data.",
    )
    parser.add_argument(
        "--gold-path",
        default=str(GOLD_PATH),
        help="Root path for gold analytics data.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    stage = args.stage
    ingest_date = args.ingest_date

    if stage == "bronze":
        bronze_path = os.path.join(args.bronze_base_path, f"ingest_date={ingest_date}") if ingest_date else args.bronze_base_path
        validate_bronze_raw(bronze_path)
    else:
        spark = create_spark_session()
        try:
            if stage == "silver":
                validate_silver_parquet(spark, args.silver_path, ingest_date)
            elif stage == "gold":
                validate_gold_analytics(spark, args.gold_path, ingest_date)
        finally:
            spark.stop()

    print(f"{stage.capitalize()} validation completed successfully.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ERROR: {exc}")
        sys.exit(1)
