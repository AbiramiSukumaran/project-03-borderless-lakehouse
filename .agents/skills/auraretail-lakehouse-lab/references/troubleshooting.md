# Project 3 — Interactive Lab Troubleshooting Reference

Read this reference only when a learner encounters an error during the lab.

1. **BigQuery 4-part join fails with `Dataset ... was not found in location US` or cross-location join error:**
   - Cause: Project 1's `auraretail_ds` lives in multi-region **`US`**, whereas the lakehouse GCS bucket or BigLake catalog `--primary-location` was created in a single region (like `us-central1`).
   - Fix: Ensure `BQ_LOCATION="US"` and `LAKEHOUSE_PRIMARY_LOCATION="us"` in `.env`, recreate the bucket in `US` and the BigLake catalog with `--primary-location=us`.
2. **BigLake catalog creation succeeds, but binding `roles/storage.objectUser` to `biglake-service-account` fails with `Service account ... does not exist`:**
   - Cause: Eventual consistency — Google Cloud provisions the BigLake catalog service account asynchronously right after `gcloud biglake iceberg catalogs create`.
   - Fix: Wait 15–30 seconds and re-run `./infra/02_create_lakehouse_catalog.sh` (it is idempotent and will bind the role cleanly).
3. **Managed Spark (`gcloud dataproc batches submit pyspark`) fails with `Subnetwork ... does not have Private Google Access enabled`:**
   - Cause: Dataproc Serverless workers run without external IPs and require Private Google Access on the chosen VPC subnet (`default` in `REGION`).
   - Fix: Run:
     ```bash
     source .env
     gcloud compute networks subnets update "${SPARK_SUBNET}" \
       --region="${REGION}" \
       --enable-private-ip-google-access \
       --project="${PROJECT_ID}"
     ```
4. **Managed Spark fails with `ClassNotFoundException: org.apache.iceberg.gcp.auth.GoogleAuthManager`:**
   - Cause: Older Dataproc Serverless runtime patch version (`< 2.2.60`) lacks the bundled `GoogleAuthManager` class.
   - Fix: Set `SPARK_RUNTIME_VERSION="2.3"` in `.env` (Dataproc Serverless Runtime 2.3 natively bundles Apache Spark + Iceberg GCP `GoogleAuthManager` & `GCSFileIO`).
5. **PyIceberg fails with `403 Forbidden` or `AccessDenied` reading Parquet files from GCS:**
   - Cause: Either the BigLake catalog was not created with `--credential-mode=vended-credentials`, the auto-provisioned `biglake-service-account` is missing `roles/storage.objectUser` on `gs://${GCS_LAKEHOUSE_BUCKET}`, or your local ADC credentials expired.
   - Fix: Run `gcloud auth application-default login` (or verify Cloud Shell ADC), confirm `credentialMode: VENDED_CREDENTIALS` via `gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}"`, and re-run `./infra/02_create_lakehouse_catalog.sh`.
6. **PyIceberg fails with `ModuleNotFoundError: No module named 'pyiceberg'` or missing `pyarrow`/`gcsfs`:**
   - Fix: Run `pip install -r requirements.txt` (installs `pyiceberg[pyarrow,gcsfs]>=0.9.0`, `google-auth`, and `pyarrow`).
7. **BigQuery Time Travel query (`FOR SYSTEM_TIME AS OF`) returns syntax error `Expected ")" but got keyword AS` or `Invalid snapshot time` / zero delta:**
   - Cause (syntax): In BigQuery GoogleSQL, the table alias **must** come **before** `FOR SYSTEM_TIME AS OF` (`FROM \`p.c.n.t\` AS s FOR SYSTEM_TIME AS OF TIMESTAMP '...'`), not after.
   - Cause (snapshot time): The timestamp pasted into `sql/02_bq_time_travel_audit.sql` is truncated to whole seconds (milliseconds *before* Snapshot v1 committed) or is *after* Snapshot v2 committed.
   - Fix: Preserve fractional seconds (`%Y-%m-%d %H:%M:%S.%f UTC`) or add `+1 SECOND` via `TIMESTAMP_ADD(TIMESTAMP '...', INTERVAL 1 SECOND)`, or run `source .env && python3 scripts/01_pyiceberg_vended_reader.py` to confirm the exact `v1` UTC timestamp.
8. **BigQuery Studio / Colab Enterprise asks for a runtime template at Stage 5:**
   - Cause: Fresh GCP projects do not have pre-existing custom runtime templates.
   - Fix: In BigQuery Studio UI, upload the notebook under **Explorer → Notebooks → Upload notebook** and click **Connect** to use the auto-provisioned **Default runtime** (`e2-standard-4`). Never assume unrelated custom templates exist. If running via `gcloud colab` CLI, create `auraretail-default-template` explicitly or execute the SQL files directly via `bq query --use_legacy_sql=false`.
9. **Why can't I point BigQuery at a shared public AWS S3 bucket for cross-cloud federation?**
   - Cause: BigQuery Omni and BigLake Cross-Cloud Catalog Federation require per-project AWS IAM Role OIDC trust policies (`accounts.google.com:sub`) and do not support anonymous S3 access.
   - Fix: Use the 100% GCP core stack for Project 3, or follow `optional_aws_federation/README.md` with **your own** AWS account and Glue catalog.
