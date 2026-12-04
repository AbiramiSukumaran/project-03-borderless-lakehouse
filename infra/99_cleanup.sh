#!/usr/bin/env bash
# Safe Project 3 cleanup: removes Project 3 BigLake Iceberg tables, namespace,
# catalog, lakehouse GCS bucket, executive view, and Spark execution SA.
# Preserves Project 1's `auraretail_ds` core tables and Project 2's Knowledge
# Catalog assets! (Keep Project 3's catalog & bucket if proceeding straight to Part 4!)
set -euo pipefail

if [[ -f ".env" ]]; then
  # shellcheck disable=SC1091
  source ".env"
fi

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID in .env or environment}"
BQ_DATASET="${BQ_DATASET:-auraretail_ds}"
GCS_LAKEHOUSE_BUCKET="${GCS_LAKEHOUSE_BUCKET:?Set GCS_LAKEHOUSE_BUCKET in .env}"
LAKEHOUSE_CATALOG_ID="${LAKEHOUSE_CATALOG_ID:-auraretail_lakehouse}"
ICEBERG_NAMESPACE="${ICEBERG_NAMESPACE:-fulfillment}"
SPARK_SA_NAME="${SPARK_SA_NAME:-auraretail-spark-lakehouse-sa}"
SPARK_SA_EMAIL="${SPARK_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

echo "==> Dropping Project 3 BigQuery executive view (if present)..."
bq rm -f -t "${PROJECT_ID}:${BQ_DATASET}.v_vip_fulfillment_risk" 2>/dev/null || true

echo "==> Deleting Iceberg tables from ${LAKEHOUSE_CATALOG_ID}.${ICEBERG_NAMESPACE}..."
for TABLE in warehouse_inventory partner_shipments carrier_sla_metrics; do
  gcloud biglake iceberg tables delete "${TABLE}" \
    --namespace="${ICEBERG_NAMESPACE}" \
    --catalog="${LAKEHOUSE_CATALOG_ID}" \
    --project="${PROJECT_ID}" \
    --quiet 2>/dev/null || true
done

echo "==> Deleting Iceberg namespace '${ICEBERG_NAMESPACE}'..."
gcloud biglake iceberg namespaces delete "${ICEBERG_NAMESPACE}" \
  --catalog="${LAKEHOUSE_CATALOG_ID}" \
  --project="${PROJECT_ID}" \
  --quiet 2>/dev/null || true

echo "==> Deleting BigLake Iceberg catalog '${LAKEHOUSE_CATALOG_ID}'..."
gcloud biglake iceberg catalogs delete "${LAKEHOUSE_CATALOG_ID}" \
  --project="${PROJECT_ID}" \
  --quiet 2>/dev/null || true

echo "==> Removing GCS Lakehouse bucket gs://${GCS_LAKEHOUSE_BUCKET}..."
gcloud storage rm -r "gs://${GCS_LAKEHOUSE_BUCKET}" --quiet 2>/dev/null || true

echo "==> Deleting Managed Spark execution SA '${SPARK_SA_EMAIL}'..."
gcloud iam service-accounts delete "${SPARK_SA_EMAIL}" \
  --project="${PROJECT_ID}" \
  --quiet 2>/dev/null || true

echo "==> Project 3 cleanup complete! Core \`${BQ_DATASET}\` tables preserved."
