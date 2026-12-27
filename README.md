# Cloud Data Pipeline (AWS & Azure)

An end-to-end cloud data engineering pipeline implemented for **both AWS and Azure**:
- **AWS**: S3 → AWS Glue (PySpark) → Amazon Redshift → Analytical SQL
- **Azure**: Azure Blob / ADLS Gen2 → Azure Databricks (PySpark) → Azure Synapse Analytics → T-SQL Analytics

---

## Architecture Diagrams

### AWS Architecture

```mermaid
flowchart LR
    subgraph Source["1. Ingestion (Raw Zone)"]
        A[("Raw CSV Data\n(orders, customers, products)")] --> B["Amazon S3\ns3://my-data-lake/raw/sales/"]
    end

    subgraph Processing["2. Transform (ETL Layer)"]
        B --> C["AWS Glue Crawler\n(Schema Discovery)"]
        C --> D["AWS Glue Data Catalog"]
        B --> E["AWS Glue Job (PySpark)\n• Deduplicate records\n• Handle nulls & bad dates\n• Standardize casing\n• Derive net_revenue, year/month/day"]
        D -.-> E
        E --> F["Amazon S3 (Curated Zone)\ns3://my-data-lake/processed/sales/\n(Partitioned Parquet)"]
    end

    subgraph Warehouse["3. Warehouse (Serving Layer)"]
        F -->|"COPY command\n(IAM Role)"| G[("Amazon Redshift\nfact_sales & dim_* tables")]
    end

    subgraph Analytics["4. Analytics Layer"]
        G --> H["Analytical SQL Queries\n• Monthly revenue & MoM growth\n• Top products & categories\n• Regional performance\n• Customer segmentation"]
        H --> I["BI / Dashboards\n(QuickSight / Power BI / Tableau)"]
    end

    style Source fill:#e8f4fd,stroke:#1f77b4,stroke-width:2px
    style Processing fill:#fff4e6,stroke:#ff7f0e,stroke-width:2px
    style Warehouse fill:#edf7ed,stroke:#2ca02c,stroke-width:2px
    style Analytics fill:#f3e8fd,stroke:#9467bd,stroke-width:2px
```

### Azure Architecture

```mermaid
flowchart LR
    subgraph Source["1. Ingestion (Raw Zone)"]
        A[("Raw CSV Data\n(orders, customers, products)")] --> B["Azure Blob / ADLS Gen2\nabfss://raw@acct/sales/"]
    end

    subgraph Processing["2. Transform (ETL Layer)"]
        B --> C["Azure Databricks\n(PySpark Notebook)\n• Deduplicate records\n• Handle nulls & bad dates\n• Standardize casing\n• Derive net_revenue, year/month"]
        C --> D["ADLS Gen2 (Curated Zone)\nabfss://processed@acct/sales/\n(Snappy Parquet / Delta)"]
        C -.->|"invalid rows"| Q["ADLS Gen2 (Quarantine)\nabfss://quarantine@acct/sales/"]
    end

    subgraph Warehouse["3. Warehouse (Serving Layer)"]
        D -->|"COPY INTO\n(Managed Identity)"| E[("Azure Synapse\nDedicated SQL Pool\nanalytics.fact_sales")]
    end

    subgraph Analytics["4. Analytics Layer"]
        E --> F["T-SQL Analytical Queries\n• Monthly revenue & MoM growth\n• Top 5 products\n• Regional AOV\n• Customer tiers"]
        F --> G["BI / Dashboards\n(Power BI)"]
    end

    style Source fill:#e8f4fd,stroke:#1f77b4,stroke-width:2px
    style Processing fill:#fff4e6,stroke:#ff7f0e,stroke-width:2px
    style Warehouse fill:#edf7ed,stroke:#2ca02c,stroke-width:2px
    style Analytics fill:#f3e8fd,stroke:#9467bd,stroke-width:2px
```

| Layer | AWS | Azure |
| --- | --- | --- |
| Raw & Curated Storage | Amazon S3 | Azure Blob / ADLS Gen2 |
| Transform (PySpark) | AWS Glue (`src/glue_etl_job.py`) | Azure Databricks (`src/databricks_etl_notebook.py`) |
| Data Warehouse | Amazon Redshift | Azure Synapse Dedicated SQL Pool |
| Load Command | `COPY ... FORMAT AS PARQUET` | `COPY INTO ... FILE_TYPE = 'PARQUET'` |
| Analytics SQL | `sql/03_analytical_queries.sql` | `sql/azure_synapse_analytical_queries.sql` |
| Deployment Script | `scripts/aws_cli_commands.sh` | `scripts/azure_cli_commands.sh` |

---

## Project Structure

```text
cloud-data-pipeline/
├── README.md                                  # AWS & Azure architecture diagrams + guides
├── Dockerfile                                 # Python 3.12 + OpenJDK 21 + PySpark image
├── docker-compose.yml                         # One-command local ETL & SQL runner
├── requirements.txt                           # Python dependencies for local testing
├── .gitignore                                 # Excludes generated Parquet & cache files
├── data/
│   └── raw_sales.csv                          # Sample raw CSV with intentional data quality issues
├── src/
│   ├── generate_sample_data.py                # Generates reproducible raw_sales.csv
│   ├── glue_etl_job.py                        # AWS Glue / local PySpark ETL job
│   ├── databricks_etl_notebook.py             # Azure Databricks PySpark notebook
│   └── run_analytical_queries.py              # Runs analytical SQL locally via Spark SQL
├── sql/
│   ├── 01_create_schema.sql                   # AWS Redshift DDL
│   ├── 02_load_from_s3.sql                    # AWS Redshift COPY from S3 Parquet
│   ├── 03_analytical_queries.sql              # Analytical SQL (Redshift / Postgres / Spark SQL)
│   ├── azure_synapse_schema_and_load.sql      # Azure Synapse DDL + COPY INTO
│   └── azure_synapse_analytical_queries.sql   # Analytical T-SQL for Synapse
└── scripts/
    ├── aws_cli_commands.sh                    # AWS CLI setup & Glue job commands
    └── azure_cli_commands.sh                  # Azure CLI ADLS Gen2 setup & upload commands
```

---

## Data Flow & Transformations

The sample dataset (`data/raw_sales.csv`) intentionally includes common real-world data issues:
- Duplicate `order_id` rows
- Leading/trailing spaces and inconsistent capitalization (`"  north "`, `"NORTH"`, `"North"`)
- Missing `customer_name`, `discount_pct`, or `unit_price` values
- Invalid/zero quantities or negative prices

`src/glue_etl_job.py` performs the following transformations:
1. **Ingest** raw CSV with explicit schema/type casting.
2. **Deduplicate** on `order_id` (keeps the latest valid record).
3. **Standardize** text fields (trim whitespace, title-case `region` and `category`, uppercase `status`).
4. **Filter / Quarantine** invalid rows (e.g., `quantity <= 0` or `unit_price <= 0` or unparseable dates).
5. **Handle Nulls** (fill missing `discount_pct` with `0.0`, missing `customer_name` with `'Unknown'`).
6. **Enrich** with derived columns:
   - `gross_amount = quantity * unit_price`
   - `discount_amount = gross_amount * (discount_pct / 100)`
   - `net_revenue = gross_amount - discount_amount`
   - `order_year`, `order_month`, `order_quarter` (for S3 partitioning)
7. **Write** curated output as **Snappy-compressed Parquet** (including `order_year`, `order_month`, and `order_quarter` columns so Redshift `COPY` loads every column directly).

---

## Sample Results (local run on sample data)

50 raw rows → 45 valid, 3 quarantined, 2 duplicates removed.
Revenue figures count completed orders only.

| Region | Completed Orders | Net Revenue | Avg Order Value |
|--------|------------------|-------------|-----------------|
| North  | 10 | 2,941.75 | 294.17 |
| South  | 11 | 2,621.41 | 238.31 |
| East   | 9  | 2,098.10 | 233.12 |
| West   | 10 | 1,800.70 | 180.07 |

**Top product:** 4K USB-C Monitor (2,460.45, 26% of net revenue)

## Quick Start

### Option 0: Run Locally with Docker (Recommended — Zero Java Setup)

```bash
# 1. Run the PySpark ETL job (writes Parquet to data/processed_sales/ and bad rows to data/quarantined_sales/)
docker compose up --build

# 2. Run all 5 analytical SQL queries against the curated Parquet output
docker compose run --rm etl python src/run_analytical_queries.py
```

### Option A: Run Locally (Without Docker)

1. Install dependencies (Python 3.9+ and Java 11/17 required for PySpark):
   ```bash
   pip install -r requirements.txt
   ```
2. (Optional) Regenerate sample CSV data:
   ```bash
   python src/generate_sample_data.py
   ```
3. Run the PySpark ETL job in local mode:
   ```bash
   python src/glue_etl_job.py \
     --mode local \
     --input data/raw_sales.csv \
     --output data/processed_sales
   ```
   This writes partitioned Parquet files to `data/processed_sales/` and prints a summary of record counts and revenue.

### Option B: Deploy & Run on AWS

1. **Upload raw CSV to S3**:
   ```bash
   aws s3 mb s3://YOUR-BUCKET-NAME
   aws s3 cp data/raw_sales.csv s3://YOUR-BUCKET-NAME/raw/sales/raw_sales.csv
   ```
2. **Upload ETL script to S3**:
   ```bash
   aws s3 cp src/glue_etl_job.py s3://YOUR-BUCKET-NAME/scripts/glue_etl_job.py
   ```
3. **Create & run the AWS Glue job**:
   See [scripts/aws_cli_commands.sh](scripts/aws_cli_commands.sh) for the full `aws glue create-job` and `start-job-run` commands.
4. **Create Redshift schema & load data**:
   - Run `sql/01_create_schema.sql` in the Redshift Query Editor v2.
   - Update `<YOUR-BUCKET-NAME>` and `<YOUR-REDSHIFT-IAM-ROLE-ARN>` in `sql/02_load_from_s3.sql` and execute it.
5. **Run analytical SQL queries**:
   - Execute `sql/03_analytical_queries.sql` to view revenue trends, top products, regional breakdown, and customer retention/segmentation.

### Option C: Deploy & Run on Azure

1. **Create ADLS Gen2 storage & upload raw CSV**:
   - Edit the placeholder variables in [scripts/azure_cli_commands.sh](scripts/azure_cli_commands.sh) and run it to create the Resource Group, Storage Account, `raw`/`processed`/`quarantine` containers, and upload `data/raw_sales.csv`.
2. **Run Databricks PySpark ETL**:
   - Import `src/databricks_etl_notebook.py` into Azure Databricks.
   - Set the notebook widgets (`storage_account`, `raw_path`, `processed_path`, `quarantine_path`) and run all cells (optionally toggle `write_delta` to `true` to also register a Delta table).
3. **Create Synapse schema & load Parquet**:
   - Replace `<STORAGE_ACCOUNT>` in `sql/azure_synapse_schema_and_load.sql` and run it in Azure Synapse Studio.
4. **Run analytical T-SQL queries**:
   - Execute `sql/azure_synapse_analytical_queries.sql` in Azure Synapse Studio.

---

## Sample Analytical Questions Answered

1. What is the **monthly revenue and Month-over-Month (MoM) growth %**?
2. Which **product categories and top 5 products** drive the most net revenue?
3. How does revenue and average order value (AOV) break down by **region**?
4. Who are the **top 10 customers** by lifetime spend, and how are they segmented (`VIP`, `Regular`, `Occasional`)?
5. What is the **order cancellation/return rate** by category and region?
6. What is the impact of **discounts** on net revenue vs. gross sales?
