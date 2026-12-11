#!/usr/bin/env bash
# Optional Add-On: Creates a BigLake Federated Iceberg REST Catalog mirroring an
# existing AWS Glue Data Catalog (Amazon S3) using YOUR OWN AWS account and IAM Role.
# See optional_aws_federation/README.md for AWS OIDC trust setup prerequisites.
set -euo pipefail

PROJECT_ID="${PROJECT_ID:?Set PROJECT_ID}"
AWS_FEDERATED_CATALOG_ID="${AWS_FEDERATED_CATALOG_ID:-auraretail_aws_glue_catalog}"
GLUE_AWS_REGION="${GLUE_AWS_REGION:?Set GLUE_AWS_REGION (e.g., us-east-1)}"
GLUE_AWS_ROLE_ARN="${GLUE_AWS_ROLE_ARN:?Set GLUE_AWS_ROLE_ARN (e.g., arn:aws:iam::123456789012:role/BigQueryGlueFederationRole)}"
GLUE_WAREHOUSE="${GLUE_WAREHOUSE:?Set GLUE_WAREHOUSE (e.g., 123456789012 or 123456789012:s3tablescatalog/your-table-bucket)}"
PRIMARY_LOCATION="${PRIMARY_LOCATION:-us}"
REFRESH_INTERVAL="${REFRESH_INTERVAL:-15m}"

echo "==> Ensuring BigLake API is enabled on ${PROJECT_ID}..."
gcloud services enable biglake.googleapis.com --project="${PROJECT_ID}"

echo "==> Creating BigLake Federated Catalog '${AWS_FEDERATED_CATALOG_ID}' -> AWS Glue (${GLUE_AWS_REGION})..."
gcloud biglake iceberg catalogs create "${AWS_FEDERATED_CATALOG_ID}" \
  --project="${PROJECT_ID}" \
  --catalog-type=federated \
  --federated-catalog-type=glue \
  --federated-catalog-identity-mode=service-identity \
  --glue-aws-region="${GLUE_AWS_REGION}" \
  --glue-aws-role-arn="${GLUE_AWS_ROLE_ARN}" \
  --glue-warehouse="${GLUE_WAREHOUSE}" \
  --primary-location="${PRIMARY_LOCATION}" \
  --cross-cloud-cache=enabled \
  --refresh-interval="${REFRESH_INTERVAL}" \
  --description="Optional BYO-AWS Glue / S3 federated catalog for AuraRetail Borderless Lakehouse"

echo ""
echo "==> Inspect catalog metadata & service identity to finalize your AWS IAM Role trust policy:"
gcloud biglake iceberg catalogs describe "${AWS_FEDERATED_CATALOG_ID}" --project="${PROJECT_ID}"
