# Optional Add-On: Bring Your Own AWS Glue / S3 Cross-Cloud Federation

> **Why is this optional (and not using a shared public S3 bucket)?**
> BigQuery Omni and BigLake Cross-Cloud Catalog Federation **never allow anonymous/public S3 access**—even for public buckets. Every GCP project requires its own AWS IAM Role + OIDC trust handshake (`accounts.google.com:sub`), and exposing a shared S3 bucket bills AWS egress costs directly to the bucket owner.
>
> For that reason, Project 3's **core reproducible lab** runs 100% on Google Cloud (**GCS + BigLake Iceberg REST Catalog + Credential Vending**), delivering zero-copy multi-engine interoperability across Managed Spark, BigQuery, and PyIceberg and handing off cleanly to **Part 4 (AlloyDB `USING iceberg`)**.

If you **already own an AWS account** with Apache Iceberg tables registered in **AWS Glue Data Catalog** on Amazon S3, you can extend AuraRetail's Borderless Lakehouse across clouds using Google Cloud's GA **BigLake Federated Catalog** CLI (`--catalog-type=federated --federated-catalog-type=glue`).

---

## Prerequisites (On Your Own AWS Account)
1. An **AWS Glue Data Catalog** database containing Apache Iceberg tables backed by an **Amazon S3** bucket (e.g., in `us-east-1`).
2. An **AWS IAM OIDC Identity Provider** for `https://accounts.google.com`.
3. An **AWS IAM Role** (`GLUE_AWS_ROLE_ARN`) granting read permissions on your Glue database/tables (`glue:GetDatabase`, `glue:GetTable`, `glue:GetTables`, `glue:GetPartitions`) and S3 bucket (`s3:GetObject`, `s3:ListBucket`) whose trust policy trusts your GCP BigLake federated catalog identity.

---

## Run the Cross-Cloud Catalog Federation Script

```bash
export PROJECT_ID="your-gcp-project-id"
export AWS_FEDERATED_CATALOG_ID="auraretail_aws_glue_catalog"
export GLUE_AWS_REGION="us-east-1"
export GLUE_AWS_ROLE_ARN="arn:aws:iam::123456789012:role/BigQueryGlueFederationRole"
export GLUE_WAREHOUSE="s3://your-own-aws-iceberg-bucket/warehouse"

./optional_aws_federation/setup_aws_glue_federated_catalog.sh
```

Once created (and your AWS IAM trust policy authorizes the BigLake service identity), you can join AWS Glue / S3 Iceberg tables **directly alongside `auraretail_ds` and your GCS Iceberg catalog** in a single BigQuery SQL query using 4-part P.C.N.T. naming:

```sql
SELECT
  o.region,
  COUNT(DISTINCT o.order_id) AS orders_checked,
  SUM(ext.partner_stock_units) AS aws_s3_partner_units
FROM `YOUR_PROJECT_ID.auraretail_ds.orders` AS o
JOIN `YOUR_PROJECT_ID.auraretail_aws_glue_catalog.<glue_db>.<iceberg_table>` AS ext
  ON o.product_category = ext.product_category
GROUP BY o.region;
```

> **Official Reference:** [Set up a Cross-Cloud Lakehouse (Google Cloud Documentation)](https://docs.cloud.google.com/lakehouse/docs/set-up-cross-cloud-lakehouse)
