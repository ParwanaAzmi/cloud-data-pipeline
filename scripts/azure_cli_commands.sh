#!/usr/bin/env bash
# End-to-end Azure CLI commands to set up ADLS Gen2 / Blob containers and upload sample CSV.
# Replace placeholder values before running.

set -euo pipefail

RESOURCE_GROUP="rg-cloud-data-pipeline"
LOCATION="eastus"
STORAGE_ACCOUNT="youruniquedatalakeacct"  # lowercase letters & numbers only, 3-24 chars

echo "1. Creating Resource Group..."
az group create --name "${RESOURCE_GROUP}" --location "${LOCATION}"

echo "2. Creating ADLS Gen2 Storage Account (hierarchical namespace enabled)..."
az storage account create \
  --name "${STORAGE_ACCOUNT}" \
  --resource-group "${RESOURCE_GROUP}" \
  --location "${LOCATION}" \
  --sku Standard_LRS \
  --kind StorageV2 \
  --enable-hierarchical-namespace true

echo "3. Creating raw, processed, and quarantine containers..."
for CONTAINER in raw processed quarantine; do
  az storage container create \
    --name "${CONTAINER}" \
    --account-name "${STORAGE_ACCOUNT}" \
    --auth-mode login
done

echo "4. Uploading sample raw CSV to ADLS Gen2..."
az storage fs file upload \
  --file-system raw \
  --source data/raw_sales.csv \
  --path sales/raw_sales.csv \
  --account-name "${STORAGE_ACCOUNT}" \
  --auth-mode login \
  --overwrite true

echo "5. Next steps:"
echo "   - Import src/databricks_etl_notebook.py into your Azure Databricks workspace"
echo "   - Update widget 'storage_account' / paths to '${STORAGE_ACCOUNT}' and run the notebook"
echo "   - Run sql/azure_synapse_schema_and_load.sql in Azure Synapse Studio"
echo "   - Run sql/azure_synapse_analytical_queries.sql for business insights"
