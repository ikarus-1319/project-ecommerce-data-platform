import argparse
import json
import os
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    regexp_extract,
    regexp_replace,
    trim,
)
from pyspark.sql.types import DoubleType, IntegerType

project_root = Path(__file__).resolve().parents[3]
BRONZE_BASE_PATH = project_root / "data" / "bronze"
SILVER_PATH = project_root / "data" / "silver"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("BronzeToSilverProducts")
        .getOrCreate()
    )


def read_bronze_json(bronze_path):
    # Chỉ lấy file info_book.json
    json_file = os.path.join(bronze_path, "info_book.json")
    
    if not os.path.exists(json_file):
        raise FileNotFoundError(f"File not found: {json_file}")

    records = []
    with open(json_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    if isinstance(data, dict):
        for product_id, product_data in data.items():
            if isinstance(product_data, dict):
                product_data = dict(product_data)
                product_data["product_id"] = product_id
                records.append(product_data)
            else:
                records.append({"product_id": product_id, "value": product_data})

    elif isinstance(data, list):
        for item in data:
            if isinstance(item, dict):
                records.append(item)
            else:
                records.append({"value": item})

    else:
        raise ValueError(f"Unsupported JSON structure in file: {json_file}")

    if not records:
        raise ValueError(f"No records were extracted from {json_file}")

    return records


def transform_products(df, ingest_date):
    """
    Clean and normalize bronze product data.
    """
    return (
        df
        .withColumnRenamed("name", "title")
        .withColumn(
            "price_excl_tax",
            regexp_replace(col("price_excl_tax"), r"[^0-9.]", "").cast(DoubleType()),
        )
        .withColumn(
            "price_incl_tax",
            regexp_replace(col("price_incl_tax"), r"[^0-9.]", "").cast(DoubleType()),
        )
        .withColumn(
            "tax",
            regexp_replace(col("tax"), r"[^0-9.]", "").cast(DoubleType()),
        )
        .withColumn(
            "stock",
            regexp_extract(col("availability"), r"(\d+)", 1).cast(IntegerType()),
        )
        .withColumn("rating", col("rating").cast(IntegerType()))
        .withColumn(
            "number_of_reviews", col("number_of_reviews").cast(IntegerType())
        )
        .withColumn("title", trim(col("title")))
        .withColumn("category", trim(col("category")))
        .withColumn("description", trim(col("description")))
        .withColumn("processed_at", current_timestamp())
        .withColumn("ingest_date", lit(ingest_date))
    )


def validate_products(df):
    """
    Basic data quality validation.
    """
    return (
        df
        .filter(col("product_id").isNotNull())
        .filter(col("title").isNotNull())
        .filter(col("price_incl_tax") > 0)
        .filter(col("rating").between(1, 5))
        .dropDuplicates(["product_id"])
    )


def parse_args():
    parser = argparse.ArgumentParser(
        description="Convert bronze JSON product data into silver parquet output."
    )
    parser.add_argument(
        "--ingest-date",
        default=datetime.today().strftime("%Y-%m-%d"),
        help="Date partition for bronze input and silver output (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--bronze-base-path",
        default=str(BRONZE_BASE_PATH),
        help="Root path for bronze data.",
    )
    parser.add_argument(
        "--silver-path",
        default=str(SILVER_PATH),
        help="Output path for silver parquet data.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    ingest_date = args.ingest_date
    bronze_input_path = os.path.join(str(args.bronze_base_path), f"ingest_date={ingest_date}")
    silver_output_path = str(args.silver_path)

    print(f"Reading bronze data from: {bronze_input_path}")
    records = read_bronze_json(bronze_input_path)

    spark = create_spark_session()
    df = spark.createDataFrame(records)

    print("Transforming bronze -> silver...")
    transformed_df = transform_products(df, ingest_date)

    print("Running data quality validations...")
    validated_df = validate_products(transformed_df)

    print(f"Writing silver parquet to: {silver_output_path}")
    (
        validated_df
        .write
        .mode("overwrite")
        .partitionBy("ingest_date")
        .parquet(silver_output_path)
    )

    print("Bronze -> Silver pipeline completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
