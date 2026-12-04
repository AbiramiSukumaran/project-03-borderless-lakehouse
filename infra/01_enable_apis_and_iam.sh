#!/usr/bin/env bash
# Enables required APIs for Project 3 (Borderless Lakehouse: BigLake Iceberg REST
# Catalog, Managed Service for Apache Spark, BigQuery 4-Part P.C.N.T., Knowledge
# Catalog, and Colab Enterprise) and binds least-privilege IAM roles.
set -euo pipefail

if [[ -f ".env" ]]; then
  # shellcheck disable=SC1091
  source ".env"
fi

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID in .env or environment}"
REGION="${REGION:-us-central1}"
PRINCIPAL_EMAIL="${PRINCIPAL_EMAIL:?Set PRINCIPAL_EMAIL (e.g., user:you@example.com)}"
SPARK_SA_NAME="${SPARK_SA_NAME:-auraretail-spark-lakehouse-sa}"
SPARK_SA_EMAIL="${SPARK_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
SPARK_SUBNET="${SPARK_SUBNET:-default}"

echo "==> Setting active project: ${PROJECT_ID}"
gcloud config set project "${PROJECT_ID}"

echo "==> Enabling required Google Cloud APIs..."
gcloud services enable \
  biglake.googleapis.com \
  bigquery.googleapis.com \
  dataproc.googleapis.com \
  storage.googleapis.com \
  dataplex.googleapis.com \
  compute.googleapis.com \
  dataform.googleapis.com \
  aiplatform.googleapis.com \
  iamcredentials.googleapis.com \
  serviceusage.googleapis.com

echo "==> Ensuring Private Google Access is enabled on subnet '${SPARK_SUBNET}' (${REGION}) for Managed Spark..."
gcloud compute networks subnets update "${SPARK_SUBNET}" \
  --region="${REGION}" \
  --enable-private-ip-google-access \
  --project="${PROJECT_ID}" \
  --quiet 2>/dev/null || echo "    Note: Could not auto-update subnet '${SPARK_SUBNET}'; verify Private Google Access is enabled."

echo "==> Creating dedicated Managed Spark Execution Service Account: ${SPARK_SA_EMAIL}..."
gcloud iam service-accounts create "${SPARK_SA_NAME}" \
  --project="${PROJECT_ID}" \
  --display-name="AuraRetail Spark Lakehouse SA" \
  --description="Least-privilege execution SA for Managed Spark jobs writing to BigLake Iceberg REST Catalog" \
  2>/dev/null || echo "    Service account already exists; continuing."

echo "==> [Identity 1/2] Binding End-User IAM roles to ${PRINCIPAL_EMAIL}..."
# NOTE: Credential Vending decouples data-plane GCS permissions from analysts!
# Analysts receive BigLake catalog roles (not blanket GCS bucket permissions).
USER_ROLES=(
  "roles/biglake.admin"
  "roles/bigquery.jobUser"
  "roles/bigquery.dataEditor"
  "roles/bigquery.studioUser"
  "roles/dataproc.editor"
  "roles/dataplex.catalogViewer"
  "roles/aiplatform.colabEnterpriseUser"
  "roles/serviceusage.serviceUsageConsumer"
)
for ROLE in "${USER_ROLES[@]}"; do
  echo "    User -> ${ROLE}"
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="${PRINCIPAL_EMAIL}" \
    --role="${ROLE}" \
    --condition=None \
    --quiet >/dev/null
done

gcloud iam service-accounts add-iam-policy-binding "${SPARK_SA_EMAIL}" \
  --project="${PROJECT_ID}" \
  --member="${PRINCIPAL_EMAIL}" \
  --role="roles/iam.serviceAccountUser" \
  --condition=None \
  --quiet >/dev/null

echo "==> [Identity 2/2] Binding Managed Spark SA roles to ${SPARK_SA_EMAIL}..."
SPARK_SA_ROLES=(
  "roles/dataproc.worker"
  "roles/biglake.editor"
  "roles/serviceusage.serviceUsageConsumer"
)
for ROLE in "${SPARK_SA_ROLES[@]}"; do
  echo "    Spark SA -> ${ROLE}"
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${SPARK_SA_EMAIL}" \
    --role="${ROLE}" \
    --condition=None \
    --quiet >/dev/null
done

echo "==> Project 3 APIs and IAM bindings configured cleanly!"
