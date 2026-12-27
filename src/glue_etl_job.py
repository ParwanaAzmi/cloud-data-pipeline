"""PySpark ETL Job for the Cloud Data Pipeline.

Supports two execution modes:
  1. AWS Glue mode:
     Reads from s3://<bucket>/raw/sales/ and writes Parquet to s3://<bucket>/processed/sales/.
  2. Local mode (default, for testing without AWS):
     python src/glue_etl_job.py --mode local --input data/raw_sales.csv --output data/processed_sales
"""

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sales CSV -> Curated Parquet ETL Job")
    parser.add_argument(
        "--mode",
        choices=["glue", "local"],
        default="local",
        help="Execution mode: 'glue' for AWS Glue, 'local' for local PySpark testing.",
    )
    parser.add_argument("--input", required=True, help="Input CSV path (local path or s3:// URI).")
    parser.add_argument(
        "--output", required=True, help="Output Parquet path (local path or s3:// URI)."
    )
    parser.add_argument(
        "--quarantine",
        default=None,
        help="Optional path to write rejected/invalid rows for inspection.",
    )
    # Ignore the extra arguments AWS Glue passes in (e.g. --JOB_NAME)
    args, _ = parser.parse_known_args()
    return args


def create_spark_session(mode: str) -> SparkSession:
    builder = SparkSession.builder.appName("CloudDataPipeline-SalesETL")
    if mode == "local":
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    # Ensure invalid date/numeric strings return NULL instead of raising in Spark 4.x (ANSI default = true)
    spark.conf.set("spark.sql.ansi.enabled", "false")
    return spark


def clean_and_transform(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Apply type casting, standardization, validation, deduplication, and feature derivation."""
    # 1. Standardize text fields & safely cast numeric/date columns
    typed_df = (
        raw_df.withColumn("order_date_parsed", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
        .withColumn("customer_name", F.coalesce(F.nullif(F.trim(F.col("customer_name")), F.lit("")), F.lit("Unknown")))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("category", F.initcap(F.trim(F.col("category"))))
        .withColumn("region", F.initcap(F.trim(F.col("region"))))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .withColumn("quantity", F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
        .withColumn("discount_pct", F.coalesce(F.col("discount_pct").cast(DoubleType()), F.lit(0.0)))
    )

    # 2. Split into valid and quarantined (invalid) records
    valid_condition = (
        F.col("order_id").isNotNull()
        & F.col("order_date_parsed").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("unit_price") > 0)
        & (F.col("discount_pct") >= 0)
        & (F.col("discount_pct") <= 100)
    )
    # Treat NULL results as invalid so no row silently disappears
    valid_condition = F.coalesce(valid_condition, F.lit(False))
    invalid_df = typed_df.filter(~valid_condition)

    # 3. Deduplicate valid rows, keeping the latest order_date per order_id
    latest = Window.partitionBy("order_id").orderBy(
        *[F.col(c).desc() for c in ["order_date_parsed", *raw_df.columns]]
    )
    dedup_df = (
        typed_df.filter(valid_condition)
        .withColumn("rn", F.row_number().over(latest))
        .filter("rn = 1")
        .drop("rn")
    )

    # 4. Derive business metrics and date columns
    curated_df = (
        dedup_df.drop("order_date")
        .withColumnRenamed("order_date_parsed", "order_date")
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn(
            "discount_amount",
            F.round(F.col("gross_amount") * (F.col("discount_pct") / F.lit(100.0)), 2),
        )
        .withColumn(
            "net_revenue",
            F.round(F.col("gross_amount") - F.col("discount_amount"), 2),
        )
        .withColumn("order_year", F.year(F.col("order_date")))
        .withColumn("order_month", F.month(F.col("order_date")))
        .withColumn("order_quarter", F.quarter(F.col("order_date")))
        .withColumn("etl_processed_at", F.current_timestamp())
        .select(
            "order_id",
            "order_date",
            "customer_id",
            "customer_name",
            "product_id",
            "product_name",
            "category",
            "region",
            "quantity",
            "unit_price",
            "discount_pct",
            "gross_amount",
            "discount_amount",
            "net_revenue",
            "status",
            "order_year",
            "order_month",
            "order_quarter",
            "etl_processed_at",
        )
    )

    return curated_df, invalid_df


def run_job() -> None:
    args = parse_args()
    spark = create_spark_session(args.mode)

    print(f"[INFO] Reading raw CSV from: {args.input}")
    raw_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .csv(args.input)
    )

    raw_count = raw_df.count()
    print(f"[INFO] Raw record count: {raw_count}")

    curated_df, invalid_df = clean_and_transform(raw_df)

    valid_count = curated_df.count()
    invalid_count = invalid_df.count()
    print(f"[INFO] Valid curated records: {valid_count}")
    print(f"[INFO] Quarantined (invalid) records: {invalid_count}")

    if args.quarantine and invalid_count > 0:
        print(f"[INFO] Writing invalid records to: {args.quarantine}")
        invalid_df.write.mode("overwrite").option("header", "true").csv(args.quarantine)

    print(f"[INFO] Writing Parquet output to: {args.output}")
    (
        curated_df.write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(args.output)
    )

    if args.mode == "local":
        print("\n[SUMMARY] Sample curated rows:")
        curated_df.show(5, truncate=False)
        print("[SUMMARY] Net revenue by region (COMPLETED orders):")
        (
            curated_df.filter(F.col("status") == "COMPLETED")
            .groupBy("region")
            .agg(
                F.count("*").alias("orders"),
                F.round(F.sum("net_revenue"), 2).alias("total_net_revenue"),
            )
            .orderBy(F.desc("total_net_revenue"))
            .show(truncate=False)
        )

    spark.stop()
    print("[INFO] ETL job completed successfully.")


if __name__ == "__main__":
    try:
        run_job()
    except Exception as exc:
        print(f"[ERROR] ETL job failed: {exc}", file=sys.stderr)
        sys.exit(1)
