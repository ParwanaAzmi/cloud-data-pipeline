"""Run all analytical SQL queries in sql/03_analytical_queries.sql locally using Spark SQL
against the curated Parquet output produced by src/glue_etl_job.py.
"""

import argparse
import re
from pathlib import Path

from pyspark.sql import SparkSession


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run analytical SQL queries on curated Parquet")
    parser.add_argument("--input", default="data/processed_sales", help="Path to Parquet data.")
    parser.add_argument(
        "--sql-file",
        default="sql/03_analytical_queries.sql",
        help="Path to analytical SQL file.",
    )
    return parser.parse_args()


def load_queries(sql_path: str) -> list[tuple[str, str]]:
    """Split a multi-statement SQL file into (title, sql) pairs and adapt Redshift syntax for Spark SQL."""
    raw_sql = Path(sql_path).read_text(encoding="utf-8")

    # Convert Redshift-specific ::DATE cast to Spark SQL CAST(... AS DATE)
    raw_sql = re.sub(r"([A-Za-z_]+\([^)]*\))::DATE", r"CAST(\1 AS DATE)", raw_sql)
    # Point analytics.fact_sales to the registered temp view
    raw_sql = raw_sql.replace("analytics.fact_sales", "fact_sales")

    queries = []
    for block in raw_sql.split(";"):
        lines = [line for line in block.strip().splitlines() if line.strip()]
        if not lines:
            continue
        # Extract the first descriptive comment (skipping banner lines)
        title = "Query"
        sql_lines = []
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("--"):
                cleaned = stripped.lstrip("-= ").strip()
                if cleaned and title == "Query" and not cleaned.startswith("Analytical SQL") and not cleaned.startswith("Compatible with"):
                    title = cleaned
            else:
                sql_lines.append(line)

        statement = "\n".join(sql_lines).strip()
        if statement:
            queries.append((title, statement))
    return queries


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("CloudDataPipeline-AnalyticsSQL")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print(f"[INFO] Loading curated Parquet from: {args.input}")
    df = spark.read.parquet(args.input)
    df.createOrReplaceTempView("fact_sales")
    print(f"[INFO] Loaded {df.count()} rows into temp view 'fact_sales'\n")

    queries = load_queries(args.sql_file)
    for title, query in queries:
        print("=" * 80)
        print(f"📊 {title}")
        print("=" * 80)
        spark.sql(query).show(20, truncate=False)

    spark.stop()
    print("[INFO] All analytical queries executed successfully.")


if __name__ == "__main__":
    main()
