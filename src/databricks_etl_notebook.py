# Databricks notebook source
# MAGIC %md
# MAGIC # Cloud Data Pipeline — Databricks PySpark ETL (Azure Blob / ADLS Gen2)
# MAGIC
# MAGIC Reads raw sales CSV from **Azure Data Lake Storage Gen2 (ADLS Gen2) / Blob Storage**,
# MAGIC cleans and enriches the records, quarantines invalid rows, and writes **Snappy-compressed Parquet**
# MAGIC (and optional Delta Lake) to the curated container for loading into **Azure Synapse Analytics**.

# COMMAND ----------

# Widgets make the notebook reusable across environments (dev / prod / Azure Data Factory)
dbutils.widgets.text("storage_account", "yourstorageaccount", "Storage Account Name")
dbutils.widgets.text("raw_path", "abfss://raw@yourstorageaccount.dfs.core.windows.net/sales/", "Raw CSV Path")
dbutils.widgets.text("processed_path", "abfss://processed@yourstorageaccount.dfs.core.windows.net/sales/", "Processed Parquet Path")
dbutils.widgets.text("quarantine_path", "abfss://quarantine@yourstorageaccount.dfs.core.windows.net/sales/", "Quarantine Path")
dbutils.widgets.dropdown("write_delta", "false", ["true", "false"], "Also Register Delta Table?")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

raw_path = dbutils.widgets.get("raw_path")
processed_path = dbutils.widgets.get("processed_path")
quarantine_path = dbutils.widgets.get("quarantine_path")
write_delta = dbutils.widgets.get("write_delta").lower() == "true"

# Ensure invalid date/numeric strings return NULL so they can be quarantined instead of failing the job
spark.conf.set("spark.sql.ansi.enabled", "false")

print(f"Reading raw CSV from: {raw_path}")
raw_df = (
    spark.read.option("header", "true")
    .option("inferSchema", "false")
    .csv(raw_path)
)
print(f"Raw record count: {raw_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Deduplicate, Standardize & Validate

# COMMAND ----------

dedup_df = raw_df.dropDuplicates(["order_id"])

typed_df = (
    dedup_df.withColumn("order_date_parsed", F.to_date(F.col("order_date"), "yyyy-MM-dd"))
    .withColumn(
        "customer_name",
        F.coalesce(F.nullif(F.trim(F.col("customer_name")), F.lit("")), F.lit("Unknown")),
    )
    .withColumn("product_name", F.trim(F.col("product_name")))
    .withColumn("category", F.initcap(F.trim(F.col("category"))))
    .withColumn("region", F.initcap(F.trim(F.col("region"))))
    .withColumn("status", F.upper(F.trim(F.col("status"))))
    .withColumn("quantity", F.col("quantity").cast(IntegerType()))
    .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
    .withColumn("discount_pct", F.coalesce(F.col("discount_pct").cast(DoubleType()), F.lit(0.0)))
)

valid_condition = (
    F.col("order_id").isNotNull()
    & F.col("order_date_parsed").isNotNull()
    & (F.col("quantity") > 0)
    & (F.col("unit_price") > 0)
    & (F.col("discount_pct") >= 0)
    & (F.col("discount_pct") <= 100)
)

invalid_df = typed_df.filter(~valid_condition)

curated_df = (
    typed_df.filter(valid_condition)
    .drop("order_date")
    .withColumnRenamed("order_date_parsed", "order_date")
    .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn(
        "discount_amount",
        F.round(F.col("gross_amount") * (F.col("discount_pct") / F.lit(100.0)), 2),
    )
    .withColumn("net_revenue", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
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

print(f"Valid curated records: {curated_df.count()}")
print(f"Quarantined (invalid) records: {invalid_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Write Quarantine & Curated Outputs to ADLS Gen2 / Blob Storage

# COMMAND ----------

if invalid_df.count() > 0:
    print(f"Writing quarantined records to: {quarantine_path}")
    invalid_df.write.mode("overwrite").option("header", "true").csv(quarantine_path)

print(f"Writing Snappy Parquet output to: {processed_path}")
(
    curated_df.write.mode("overwrite")
    .option("compression", "snappy")
    .parquet(processed_path)
)

if write_delta:
    delta_table = "analytics.fact_sales"
    spark.sql("CREATE SCHEMA IF NOT EXISTS analytics")
    curated_df.write.mode("overwrite").format("delta").saveAsTable(delta_table)
    print(f"Registered Delta table: {delta_table}")

# COMMAND ----------

# Quick preview in Databricks UI
display(curated_df.orderBy("order_date"))
