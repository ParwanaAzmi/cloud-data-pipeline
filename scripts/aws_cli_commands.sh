#!/usr/bin/env bash
# End-to-end AWS CLI commands to deploy and run the pipeline.
# Replace placeholder values before running.

set -euo pipefail

BUCKET_NAME="your-unique-data-pipeline-bucket"
REGION="us-east-1"
GLUE_ROLE_ARN="arn:aws:iam::123456789012:role/AWSGlueServiceRole-DataPipeline"
JOB_NAME="sales-csv-to-parquet-etl"

echo "1. Creating S3 bucket..."
aws s3 mb "s3://${BUCKET_NAME}" --region "${REGION}"

echo "2. Uploading raw CSV and Glue ETL script to S3..."
aws s3 cp data/raw_sales.csv "s3://${BUCKET_NAME}/raw/sales/raw_sales.csv"
aws s3 cp src/glue_etl_job.py "s3://${BUCKET_NAME}/scripts/glue_etl_job.py"

echo "3. Creating AWS Glue ETL job..."
aws glue create-job \
  --name "${JOB_NAME}" \
  --role "${GLUE_ROLE_ARN}" \
  --glue-version "4.0" \
  --worker-type "G.1X" \
  --number-of-workers 2 \
  --command "Name=glueetl,ScriptLocation=s3://${BUCKET_NAME}/scripts/glue_etl_job.py,PythonVersion=3" \
  --default-arguments "{
    \"--mode\": \"glue\",
    \"--input\": \"s3://${BUCKET_NAME}/raw/sales/\",
    \"--output\": \"s3://${BUCKET_NAME}/processed/sales/\",
    \"--quarantine\": \"s3://${BUCKET_NAME}/quarantine/sales/\",
    \"--job-bookmark-option\": \"job-bookmark-enable\"
  }"

echo "4. Starting AWS Glue job run..."
RUN_ID=$(aws glue start-job-run --job-name "${JOB_NAME}" --query 'JobRunId' --output text)
echo "Started Glue Job Run: ${RUN_ID}"

echo "5. Next steps:"
echo "   - Monitor job: aws glue get-job-run --job-name ${JOB_NAME} --run-id ${RUN_ID}"
echo "   - Run sql/01_create_schema.sql in Amazon Redshift Query Editor v2"
echo "   - Run sql/02_load_from_s3.sql to COPY Parquet data into analytics.fact_sales"
echo "   - Run sql/03_analytical_queries.sql for business insights"
