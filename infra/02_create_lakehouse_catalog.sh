#!/usr/bin/env bash
# Provisions the GCS open lakehouse warehouse bucket (US multi-region to match
# Project 1's `auraretail_ds`), creates the BigLake Iceberg REST Catalog in
# `vended-credentials` mode, grants the auto-provisioned BigLake catalog service
# account `roles/storage.objectUser`, and creates the `fulfillment` namespace.
set -euo pipefail

if [[ -f ".env" ]]; then
  # shellcheck disable=SC1091
  source ".env"
fi

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID in .env or environment}"
BQ_LOCATION="${BQ_LOCATION:-US}"
GCS_LAKEHOUSE_BUCKET="${GCS_LAKEHOUSE_BUCKET:?Set GCS_LAKEHOUSE_BUCKET in .env}"
LAKEHOUSE_CATALOG_ID="${LAKEHOUSE_CATALOG_ID:-auraretail_lakehouse}"
LAKEHOUSE_PRIMARY_LOCATION="${LAKEHOUSE_PRIMARY_LOCATION:-us}"
ICEBERG_NAMESPACE="${ICEBERG_NAMESPACE:-fulfillment}"
SPARK_SA_NAME="${SPARK_SA_NAME:-auraretail-spark-lakehouse-sa}"
SPARK_SA_EMAIL="${SPARK_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

echo "==> [1/4] Creating GCS Lakehouse bucket gs://${GCS_LAKEHOUSE_BUCKET} (location: ${BQ_LOCATION})..."
if gcloud storage buckets describe "gs://${GCS_LAKEHOUSE_BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "    Bucket gs://${GCS_LAKEHOUSE_BUCKET} already exists; continuing."
else
  gcloud storage buckets create "gs://${GCS_LAKEHOUSE_BUCKET}" \
    --project="${PROJECT_ID}" \
    --location="${BQ_LOCATION}" \
    --uniform-bucket-level-access
fi

echo "==> [2/4] Creating BigLake Iceberg REST Catalog '${LAKEHOUSE_CATALOG_ID}' (vended-credentials mode)..."
if gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "    BigLake catalog '${LAKEHOUSE_CATALOG_ID}' already exists; continuing."
else
  gcloud biglake iceberg catalogs create "${LAKEHOUSE_CATALOG_ID}" \
    --project="${PROJECT_ID}" \
    --catalog-type=biglake \
    --primary-location="${LAKEHOUSE_PRIMARY_LOCATION}" \
    --default-location="gs://${GCS_LAKEHOUSE_BUCKET}/warehouse" \
    --credential-mode=vended-credentials \
    --description="AuraRetail Borderless Lakehouse Apache Iceberg REST Catalog (Part 3 & Part 4)"
fi

echo "==> [3/4] Granting auto-provisioned BigLake Catalog SA storage permissions for Credential Vending..."
CATALOG_SA=""
for ATTEMPT in 1 2 3 4 5; do
  CATALOG_SA=$(gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}" \
    --project="${PROJECT_ID}" \
    --format="value(biglake-service-account)" 2>/dev/null || true)
  if [[ -z "${CATALOG_SA}" ]]; then
    CATALOG_SA=$(gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}" \
      --project="${PROJECT_ID}" \
      --format="value(biglakeServiceAccount)" 2>/dev/null || true)
  fi
  if [[ -n "${CATALOG_SA}" ]]; then
    break
  fi
  echo "    Waiting for BigLake catalog service account provisioning (attempt ${ATTEMPT}/5)..."
  sleep 5
done

if [[ -z "${CATALOG_SA}" ]]; then
  echo "ERROR: Could not retrieve auto-provisioned biglake-service-account for catalog '${LAKEHOUSE_CATALOG_ID}'." >&2
  echo "Run: gcloud biglake iceberg catalogs describe ${LAKEHOUSE_CATALOG_ID} --project=${PROJECT_ID}" >&2
  exit 1
fi

echo "    BigLake Catalog SA: ${CATALOG_SA}"
# Retry briefly to handle eventual consistency right after SA creation
IAM_BOUND=0
for ATTEMPT in 1 2 3 4; do
  if gcloud storage buckets add-iam-policy-binding "gs://${GCS_LAKEHOUSE_BUCKET}" \
    --member="serviceAccount:${CATALOG_SA}" \
    --role="roles/storage.objectUser" \
    --condition=None \
    --quiet >/dev/null 2>&1; then
    IAM_BOUND=1
    break
  fi
  echo "    Waiting for SA propagation before binding bucket IAM (attempt ${ATTEMPT}/4)..."
  sleep 8
done
if [ "${IAM_BOUND}" -ne 1 ]; then
  echo "ERROR: Failed to bind roles/storage.objectUser for ${CATALOG_SA} after 4 attempts." >&2
  exit 1
fi

# Grant Spark SA staging/deps access on the bucket (for reading CSV staging + Dataproc deps-bucket)
echo "    Granting Spark SA staging/deps bucket access (analysts still have ZERO direct bucket IAM)..."
gcloud storage buckets add-iam-policy-binding "gs://${GCS_LAKEHOUSE_BUCKET}" \
  --member="serviceAccount:${SPARK_SA_EMAIL}" \
  --role="roles/storage.objectUser" \
  --condition=None \
  --quiet >/dev/null

echo "==> [4/4] Creating Iceberg namespace '${ICEBERG_NAMESPACE}' inside '${LAKEHOUSE_CATALOG_ID}'..."
if gcloud biglake iceberg namespaces describe "${ICEBERG_NAMESPACE}" \
  --catalog="${LAKEHOUSE_CATALOG_ID}" \
  --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "    Namespace '${ICEBERG_NAMESPACE}' already exists; continuing."
else
  gcloud biglake iceberg namespaces create "${ICEBERG_NAMESPACE}" \
    --catalog="${LAKEHOUSE_CATALOG_ID}" \
    --project="${PROJECT_ID}"
fi

echo ""
echo "==> BigLake Borderless Lakehouse catalog ready!"
echo "    REST Endpoint : https://biglake.googleapis.com/iceberg/v1/restcatalog"
echo "    Warehouse URI : bl://projects/${PROJECT_ID}/catalogs/${LAKEHOUSE_CATALOG_ID}"
echo "    BigQuery P.C.N: \`${PROJECT_ID}.${LAKEHOUSE_CATALOG_ID}.${ICEBERG_NAMESPACE}.<table_name>\`"
echo "    Catalog SA    : ${CATALOG_SA}"
