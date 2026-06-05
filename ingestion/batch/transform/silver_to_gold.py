import argparse
import os
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    lit,
    max as spark_max,
    min as spark_min,
    round,
    sum as spark_sum,
    when,
)

project_root = Path(__file__).resolve().parents[3]
DEFAULT_SILVER_PATH = project_root / "data" / "silver"
DEFAULT_GOLD_PATH = project_root / "data" / "gold"
LOW_STOCK_THRESHOLD = 5


def create_spark_session() -> SparkSession:
    return SparkSession.builder.appName("SilverToGoldAnalytics").getOrCreate()


def read_silver_data(spark: SparkSession, silver_path: str, ingest_date: Optional[str] = None) -> DataFrame:
    path = silver_path
    if ingest_date:
        path = os.path.join(silver_path, f"ingest_date={ingest_date}")

    if not os.path.exists(path):
        raise FileNotFoundError(f"Silver path not found: {path}")

    return spark.read.parquet(path)


def prepare_trusted_silver(df: DataFrame, ingest_date: Optional[str] = None) -> DataFrame:
    result = (
        df
        .withColumn("price_excl_tax", col("price_excl_tax").cast("double"))
        .withColumn("price_incl_tax", col("price_incl_tax").cast("double"))
        .withColumn("tax", col("tax").cast("double"))
        .withColumn("stock", col("stock").cast("int"))
        .withColumn("rating", col("rating").cast("int"))
        .withColumn("number_of_reviews", col("number_of_reviews").cast("int"))
        .withColumn("processed_at", current_timestamp())
    )

    if ingest_date:
        result = result.withColumn("ingest_date", lit(ingest_date))

    return result


def build_dim_book(df: DataFrame) -> DataFrame:
    return (
        df.select(
            "product_id",
            "title",
            "category",
            "product_type",
            "price_excl_tax",
            "price_incl_tax",
            "tax",
            "stock",
            "rating",
            "number_of_reviews",
            "availability",
            "description",
            "ingest_date",
            "processed_at",
        )
        .dropDuplicates(["product_id"])
    )


def build_dim_category(df: DataFrame) -> DataFrame:
    return (
        df.select("category", "product_type")
        .dropDuplicates()
        .withColumnRenamed("category", "category_name")
        .withColumn("category_id", col("category_name"))
        .withColumn("created_at", current_timestamp())
        .select("category_id", "category_name", "product_type", "created_at")
    )


def build_fact_book_daily(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("low_stock_flag", when(col("stock") < LOW_STOCK_THRESHOLD, True).otherwise(False))
        .withColumn(
            "price_band",
            when(col("price_incl_tax") < 10, "low")
            .when(col("price_incl_tax") < 20, "mid")
            .otherwise("high"),
        )
        .select(
            "ingest_date",
            "product_id",
            "price_incl_tax",
            "price_excl_tax",
            "tax",
            "stock",
            "rating",
            "number_of_reviews",
            "low_stock_flag",
            "price_band",
            "processed_at",
        )
    )


def build_category_summary(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("ingest_date", "category", "product_type").agg(
            count("product_id").alias("book_count"),
            round(avg("price_incl_tax"), 2).alias("avg_price_incl_tax"),
            round(avg("price_excl_tax"), 2).alias("avg_price_excl_tax"),
            round(avg("tax"), 2).alias("avg_tax"),
            round(avg("rating"), 2).alias("avg_rating"),
            spark_sum("stock").alias("total_stock"),
            spark_sum("number_of_reviews").alias("total_reviews"),
            spark_min("price_incl_tax").alias("min_price_incl_tax"),
            spark_max("price_incl_tax").alias("max_price_incl_tax"),
        )
    )


def build_rating_summary(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("ingest_date", "rating").agg(
            count("product_id").alias("total_books"),
            round(avg("price_incl_tax"), 2).alias("avg_price"),
            spark_sum("stock").alias("total_stock"),
        )
    )


def build_inventory_summary(df: DataFrame) -> DataFrame:
    low_stock_flag = when(col("stock") < LOW_STOCK_THRESHOLD, 1).otherwise(0)
    inventory_df = (
        df.groupBy("ingest_date", "category").agg(
            spark_sum("stock").alias("total_stock"),
            round(avg("stock"), 2).alias("avg_stock"),
            spark_sum(low_stock_flag).alias("low_stock_books"),
        )
    )

    try:
        low_stock_df = (
            df.filter(col("stock") < LOW_STOCK_THRESHOLD)
            .select("ingest_date", "category", "product_id", "stock")
        )
        print("Low-stock sample (up to 20 rows):")
        low_stock_df.show(20, truncate=False)
    except Exception:
        print("Warning: unable to show low-stock sample for logging")

    return inventory_df


def write_df_partitioned(df: DataFrame, path: str, partition_col: str = "ingest_date") -> None:
    (df.write.mode("overwrite").partitionBy(partition_col).parquet(path))


def write_df(df: DataFrame, path: str) -> None:
    (df.write.mode("overwrite").parquet(path))


def parse_args():
    parser = argparse.ArgumentParser(
        description="Convert trusted silver parquet into gold analytics datasets."
    )
    parser.add_argument(
        "--ingest-date",
        default=None,
        help="Date partition to process (YYYY-MM-DD). If omitted, process all silver data.",
    )
    parser.add_argument(
        "--silver-path",
        default=str(DEFAULT_SILVER_PATH),
        help="Root path to silver parquet data.",
    )
    parser.add_argument(
        "--gold-path",
        default=str(DEFAULT_GOLD_PATH),
        help="Root path to gold parquet output.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    spark = create_spark_session()

    print(f"Reading silver data from: {args.silver_path} (ingest_date={args.ingest_date})")
    silver_df = read_silver_data(spark, args.silver_path, args.ingest_date)

    print("Preparing canonical trusted silver table (in-memory)")
    trusted_silver = prepare_trusted_silver(silver_df, args.ingest_date)

    print("Building dimension tables...")
    dim_book = build_dim_book(trusted_silver)
    dim_category = build_dim_category(trusted_silver)
    fact_book_daily = build_fact_book_daily(trusted_silver)

    print("Building analytics summaries...")
    category_summary = build_category_summary(trusted_silver)
    rating_summary = build_rating_summary(trusted_silver)
    inventory_summary = build_inventory_summary(trusted_silver)

    gold_dims_path = os.path.join(args.gold_path, "dimensions")
    gold_facts_path = os.path.join(args.gold_path, "facts")
    gold_analytics_path = os.path.join(args.gold_path, "analytics")

    dim_book_path = os.path.join(gold_dims_path, "dim_book")
    dim_category_path = os.path.join(gold_dims_path, "dim_category")
    fact_book_daily_path = os.path.join(gold_facts_path, "fact_book_daily")
    category_summary_path = os.path.join(gold_analytics_path, "category_summary")
    rating_summary_path = os.path.join(gold_analytics_path, "rating_summary")
    inventory_summary_path = os.path.join(gold_analytics_path, "inventory_summary")

    print(f"Writing dim_book to: {dim_book_path}")
    write_df_partitioned(dim_book, dim_book_path)

    print(f"Writing dim_category to: {dim_category_path}")
    write_df(dim_category, dim_category_path)

    print(f"Writing fact_book_daily to: {fact_book_daily_path}")
    write_df_partitioned(fact_book_daily, fact_book_daily_path)

    print(f"Writing category_summary to: {category_summary_path}")
    write_df_partitioned(category_summary, category_summary_path)

    print(f"Writing rating_summary to: {rating_summary_path}")
    write_df_partitioned(rating_summary, rating_summary_path)

    print(f"Writing inventory_summary to: {inventory_summary_path}")
    write_df_partitioned(inventory_summary, inventory_summary_path)

    print("Silver -> Gold analytics pipeline completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
