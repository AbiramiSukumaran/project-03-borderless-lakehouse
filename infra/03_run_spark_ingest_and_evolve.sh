#!/usr/bin/env bash
# Generates synthetic partner fulfillment CSVs, uploads staging files & PySpark
# scripts to GCS, and submits two Managed Service for Apache Spark jobs:
#   Job 1: Ingest Snapshot v1 into BigLake Iceberg REST Catalog (3 Iceberg tables)
#   Job 2: Run Day-2 ACID UPDATE (fix carrier glitch + restock) & Schema Evolution (Snapshot v2+)
set -euo pipefail

if [[ -f ".env" ]]; then
  # shellcheck disable=SC1091
  source ".env"
fi

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID in .env or environment}"
REGION="${REGION:-us-central1}"
GCS_LAKEHOUSE_BUCKET="${GCS_LAKEHOUSE_BUCKET:?Set GCS_LAKEHOUSE_BUCKET in .env}"
LAKEHOUSE_CATALOG_ID="${LAKEHOUSE_CATALOG_ID:-auraretail_lakehouse}"
ICEBERG_NAMESPACE="${ICEBERG_NAMESPACE:-fulfillment}"
SPARK_SA_NAME="${SPARK_SA_NAME:-auraretail-spark-lakehouse-sa}"
SPARK_SA_EMAIL="${SPARK_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
SPARK_RUNTIME_VERSION="${SPARK_RUNTIME_VERSION:-2.3}"
SPARK_SUBNET="${SPARK_SUBNET:-default}"

echo "==> [1/4] Generating deterministic partner logistics staging CSVs..."
python3 data/generate_partner_logistics_data.py --output-dir data/generated

echo "==> [2/4] Uploading staging CSVs and PySpark jobs to gs://${GCS_LAKEHOUSE_BUCKET}/..."
gcloud storage cp data/generated/*.csv "gs://${GCS_LAKEHOUSE_BUCKET}/staging/"
gcloud storage cp spark/01_ingest_partner_iceberg.py spark/02_acid_update_and_schema_evolve.py \
  "gs://${GCS_LAKEHOUSE_BUCKET}/scripts/"

SPARK_PROPS="spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}=org.apache.iceberg.spark.SparkCatalog"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.type=rest"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.warehouse=bl://projects/${PROJECT_ID}/catalogs/${LAKEHOUSE_CATALOG_ID}"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.rest.auth.type=org.apache.iceberg.gcp.auth.GoogleAuthManager"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.header.x-goog-user-project=${PROJECT_ID}"
SPARK_PROPS+=",spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.header.X-Iceberg-Access-Delegation=vended-credentials"

RUN_TS=$(date +%Y%m%d-%H%M%S)

echo "==> [3/4] Submitting Managed Spark Job 1: Iceberg Ingest (Snapshot v1)..."
gcloud dataproc batches submit pyspark \
  "gs://${GCS_LAKEHOUSE_BUCKET}/scripts/01_ingest_partner_iceberg.py" \
  --batch="auraretail-p3-ingest-${RUN_TS}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --version="${SPARK_RUNTIME_VERSION}" \
  --service-account="${SPARK_SA_EMAIL}" \
  --subnet="${SPARK_SUBNET}" \
  --deps-bucket="gs://${GCS_LAKEHOUSE_BUCKET}" \
  --properties="${SPARK_PROPS}" \
  -- \
  --catalog="${LAKEHOUSE_CATALOG_ID}" \
  --namespace="${ICEBERG_NAMESPACE}" \
  --staging-prefix="gs://${GCS_LAKEHOUSE_BUCKET}/staging"

echo "==> Pausing 15s so Snapshot v1 and Day-2 Snapshot v2 have cleanly separated UTC timestamps..."
sleep 15

echo "==> [4/4] Submitting Managed Spark Job 2: Day-2 ACID Update & Schema Evolution (Snapshot v2+)..."
gcloud dataproc batches submit pyspark \
  "gs://${GCS_LAKEHOUSE_BUCKET}/scripts/02_acid_update_and_schema_evolve.py" \
  --batch="auraretail-p3-evolve-${RUN_TS}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --version="${SPARK_RUNTIME_VERSION}" \
  --service-account="${SPARK_SA_EMAIL}" \
  --subnet="${SPARK_SUBNET}" \
  --deps-bucket="gs://${GCS_LAKEHOUSE_BUCKET}" \
  --properties="${SPARK_PROPS}" \
  -- \
  --catalog="${LAKEHOUSE_CATALOG_ID}" \
  --namespace="${ICEBERG_NAMESPACE}"

echo ""
echo "==> Managed Spark Jobs 1 & 2 completed!"
echo "    Next: Query your live Apache Iceberg tables in BigQuery via 4-part P.C.N.T. naming"
echo "    or inspect v1 -> v2 snapshots via PyIceberg: python3 scripts/01_pyiceberg_vended_reader.py"
