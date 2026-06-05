import json
import os
from pathlib import Path
from typing import Dict, Iterable, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

REQUIRED_BRONZE_FIELDS = [
    "product_id",
    "name",
    "price_excl_tax",
    "price_incl_tax",
    "tax",
    "availability",
    "rating",
    "category",
]


def read_bronze_json(bronze_date_path: str) -> List[Dict]:
    json_file = os.path.join(bronze_date_path, "info_book.json")
    if not os.path.exists(json_file):
        raise FileNotFoundError(f"Bronze JSON file not found: {json_file}")

    with open(json_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    records: List[Dict] = []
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
        raise ValueError(f"Unsupported JSON format in bronze file: {json_file}")

    if not records:
        raise ValueError(f"No bronze records found in: {json_file}")

    return records


def validate_bronze_raw(bronze_path: str) -> bool:
    print(f"Validating Bronze raw data at: {bronze_path}")
    records = read_bronze_json(bronze_path)

    missing_fields_rows = []
    seen_ids = set()
    duplicate_ids = set()

    for idx, record in enumerate(records, start=1):
        product_id = record.get("product_id")
        if not product_id:
            missing_fields_rows.append((idx, "product_id"))

        for field in REQUIRED_BRONZE_FIELDS:
            if not record.get(field) and field != "product_id":
                missing_fields_rows.append((idx, field))

        if product_id:
            if product_id in seen_ids:
                duplicate_ids.add(product_id)
            else:
                seen_ids.add(product_id)

    if missing_fields_rows:
        raise ValueError(
            f"Bronze validation failed: missing required fields in {len(missing_fields_rows)} values."
        )

    if duplicate_ids:
        raise ValueError(
            f"Bronze validation failed: found duplicate product_id values: {sorted(list(duplicate_ids))[:10]}"
        )

    print(f"Bronze validation passed: {len(records)} records, {len(duplicate_ids)} duplicates.")
    return True


def validate_silver_parquet(
    spark: SparkSession, silver_path: str, ingest_date: Optional[str] = None
) -> bool:
    partition_path = silver_path
    if ingest_date:
        partition_path = os.path.join(silver_path, f"ingest_date={ingest_date}")

    if not os.path.exists(partition_path):
        raise FileNotFoundError(f"Silver parquet path not found: {partition_path}")

    df = spark.read.parquet(partition_path)
    count = df.count()
    if count == 0:
        raise ValueError("Silver validation failed: parquet dataset is empty.")

    invalid_records = df.filter(
        col("product_id").isNull()
        | col("title").isNull()
        | col("category").isNull()
        | col("price_incl_tax").isNull()
        | col("rating").isNull()
        | (col("price_incl_tax") <= 0)
        | (col("stock") < 0)
        | (~col("rating").between(1, 5))
    )
    invalid_count = invalid_records.count()
    if invalid_count > 0:
        raise ValueError(
            f"Silver validation failed: {invalid_count} invalid rows in silver dataset."
        )

    duplicate_count = (
        df.groupBy("product_id").count().filter(col("count") > 1).count()
    )
    if duplicate_count > 0:
        raise ValueError(
            f"Silver validation failed: {duplicate_count} duplicate product_id values found."
        )

    print(f"Silver validation passed: {count} records, {duplicate_count} duplicates.")
    return True


def validate_gold_analytics(
    spark: SparkSession, gold_path: str, ingest_date: Optional[str] = None
) -> bool:
    print(f"Validating Gold analytics data at: {gold_path}")
    def resolve(path: str) -> str:
        if ingest_date:
            return os.path.join(path, f"ingest_date={ingest_date}")
        return path

    category_path = resolve(os.path.join(gold_path, "analytics", "category_summary"))
    rating_path = resolve(os.path.join(gold_path, "analytics", "rating_summary"))
    inventory_path = resolve(os.path.join(gold_path, "analytics", "inventory_summary"))

    for path in [category_path, rating_path, inventory_path]:
        if not os.path.exists(path):
            raise FileNotFoundError(f"Gold validation failed: path not found: {path}")

    category_df = spark.read.parquet(category_path)
    rating_df = spark.read.parquet(rating_path)
    inventory_df = spark.read.parquet(inventory_path)

    if category_df.filter(col("book_count") < 0).count() > 0:
        raise ValueError("Gold validation failed: negative book_count found in category_summary.")

    if rating_df.filter((col("avg_price") < 0) | (col("total_books") < 0)).count() > 0:
        raise ValueError("Gold validation failed: invalid rating_summary values detected.")

    if inventory_df.filter((col("total_stock") < 0) | (col("avg_stock") < 0)).count() > 0:
        raise ValueError("Gold validation failed: invalid inventory_summary values detected.")

    invalid_low_stock = inventory_df.filter(col("low_stock_books") < 0).count()
    if invalid_low_stock > 0:
        raise ValueError(
            "Gold validation failed: found negative low_stock_books in inventory_summary."
        )

    print("Gold validation passed: metrics look consistent.")
    return True
