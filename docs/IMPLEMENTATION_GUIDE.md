# Project 3 — Step-by-Step Implementation & Screenshot Guide

This runbook walks you through building AuraRetail's **Borderless Lakehouse** on Google Cloud using **Apache Iceberg on GCS**, **BigLake Metastore (Iceberg REST Catalog)** with **Credential Vending**, **Managed Service for Apache Spark**, **BigQuery 4-Part P.C.N.T. SQL & Time Travel**, **PyIceberg (OSS Python)**, and **Knowledge Catalog**.

---

## Prerequisites

1. **Project 1 dataset loaded:** `auraretail_ds` (`customers`, `orders`, `support_tickets`, `web_events`) exists in BigQuery multi-region **`US`** from [Project 1](https://github.com/AbiramiSukumaran/project-01-data-science-agent).
2. **Project 2 semantics recommended:** Understanding `cust_tier_cd = 1` (Enterprise VIP) and `rev_adj_flg = 'N'` (Net Revenue) from [Project 2](https://github.com/AbiramiSukumaran/project-02-knowledge-catalog-semantics).
3. **Cloud Shell** (recommended — includes `gcloud`, `bq`, `python3`, and `git`).

---

## Step 1 — Configure `.env`, Enable APIs & Bind Least-Privilege IAM

```bash
cp .env.example .env
```
Edit `.env` with your `PROJECT_ID`, `REGION` (`us-central1`), globally unique `GCS_LAKEHOUSE_BUCKET` (e.g., `<your-project-id>-auraretail-lakehouse`), and `PRINCIPAL_EMAIL`, then run:

```bash
./infra/01_enable_apis_and_iam.sh
```

**What this configures:**
- Enables `biglake`, `bigquery`, `dataproc`, `storage`, `dataplex`, `compute`, `dataform`, `aiplatform`, `iamcredentials`, and `serviceusage` APIs.
- Enables **Private Google Access** on subnet `default` (`${REGION}`) required by serverless Managed Spark.
- Creates dedicated Spark SA `auraretail-spark-lakehouse-sa` (`roles/dataproc.worker`, `roles/biglake.editor`).
- Grants your user BigLake & BigQuery roles **without** blanket GCS bucket permissions (Credential Vending handles data-plane security!).

---

## Step 2 — Provision GCS Warehouse (`US`) & BigLake Iceberg REST Catalog

```bash
./infra/02_create_lakehouse_catalog.sh
```

**Why `US` / `us` matters:** Both `gs://${GCS_LAKEHOUSE_BUCKET}` and `--primary-location=us` co-locate with Part 1's `auraretail_ds` (`US`) so BigQuery executes zero-copy 4-part joins without cross-region errors.

Verify the catalog and its auto-provisioned `biglake-service-account`:
```bash
source .env
gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}" --project="${PROJECT_ID}"
gcloud biglake iceberg namespaces list --catalog="${LAKEHOUSE_CATALOG_ID}" --project="${PROJECT_ID}"
```

📸 **Capture Screenshot 1 (`docs/images/ss_01_biglake_catalog.png`).**

---

## Step 3 — Run Managed Spark: Snapshot v1 Ingest & Day-2 ACID + Schema Evolution

```bash
./infra/03_run_spark_ingest_and_evolve.sh
```

This single script:
1. Generates 3 deterministic partner CSVs aligned to Part 1's `ORD-0000001..ORD-0030000` (`warehouse_inventory`, `partner_shipments`, `carrier_sla_metrics`).
2. Submits **Managed Spark Job 1 (`spark/01_ingest_partner_iceberg.py`)** via Dataproc Serverless Runtime **2.3** (`GoogleAuthManager` + `X-Iceberg-Access-Delegation=vended-credentials`) → commits **Snapshot v1**.
3. Waits 15 seconds, then submits **Managed Spark Job 2 (`spark/02_acid_update_and_schema_evolve.py`)** → fixes the `BATCH-2026-Q3-C` carrier glitch for `CAR-SKYLINE`, restocks `WH-APAC-SIN` Apparel, and evolves schema (`priority_reroute_eligible`, `restock_eta_days`) → commits **Snapshot v2+**.

> Note the **v1 `snapshot_id` and UTC `committed_at` timestamp** printed at the end of Job 2 (also retrievable automatically in Step 4!).

📸 **Capture Screenshot 2 (`docs/images/ss_02_managed_spark_batches.png`).**

---

## Step 4 — Read Live Iceberg via Open-Source PyIceberg (Credential Vending)

```bash
pip install -r requirements.txt
source .env
python3 scripts/01_pyiceberg_vended_reader.py
```

Verify output shows:
- Discovered namespace `fulfillment` and all 3 tables.
- Both evolved columns (`priority_reroute_eligible`, `restock_eta_days`) marked `PRESENT`.
- Complete Snapshot History (`v1 → v2 → ...`) + copy-pasteable `FOR SYSTEM_TIME AS OF` snippet.
- Critical stockout hubs read directly via PyArrow using short-lived vended tokens.

📸 **Capture Screenshot 3 (`docs/images/ss_03_pyiceberg_vended_read.png`).**

---

## Step 5 — Run BigQuery 4-Part P.C.N.T. Zero-Copy Join & Time Travel Audit

### Option A — BigQuery Studio / Colab Enterprise Notebook (Recommended)
> **BigQuery Studio UI Reminder:** Upload `.ipynb` files via **BigQuery Explorer → `<your project>` → Notebooks → `⋮` (View actions) → Upload notebook** — *not* into `/content/`!

1. Upload `notebooks/03_borderless_lakehouse_walkthrough.ipynb`, open it, and click **Connect** (BigQuery Studio automatically provisions a standard **Default runtime** — no custom Colab runtime template is required!).
2. Set `PROJECT_ID` in Cell 0 and run Stages 1–4:
   - **Stage 1:** Live 4-part P.C.N.T. zero-copy join (`auraretail_ds` × `auraretail_lakehouse.fulfillment`) + VIP Revenue-at-Risk chart.
   - **Stage 2:** Inline PyIceberg vended-credential read capturing `SNAPSHOT_V1_TS` automatically.
   - **Stage 3:** Finance Time Travel Audit (`FOR SYSTEM_TIME AS OF`) proving the exact dollar delta for `CAR-SKYLINE` before vs. after Supply Chain's Day-2 fix!
   - **Stage 4:** Creates governed view `auraretail_ds.v_vip_fulfillment_risk`.

### Option B — Direct CLI SQL Execution (`bq query`)
```bash
source .env
sed "s/YOUR_PROJECT_ID/${PROJECT_ID}/g" sql/01_bq_zero_copy_vip_risk_join.sql | bq query --use_legacy_sql=false
# Replace SNAPSHOT_V1_TIMESTAMP with the v1 UTC timestamp printed in Step 4:
sed -e "s/YOUR_PROJECT_ID/${PROJECT_ID}/g" -e "s/SNAPSHOT_V1_TIMESTAMP/<PASTE_V1_UTC_TS>/g" sql/02_bq_time_travel_audit.sql | bq query --use_legacy_sql=false
sed "s/YOUR_PROJECT_ID/${PROJECT_ID}/g" sql/03_bq_iceberg_write_back_and_kc_view.sql | bq query --use_legacy_sql=false
```

📸 **Capture Screenshot 4 (`docs/images/ss_04_bq_pcnt_vip_risk_chart.png`)** and **Screenshot 5 (`docs/images/ss_05_bq_time_travel_audit.png`)**.

---

## Step 6 — Verify Knowledge Catalog Governance

```bash
source .env
python3 scripts/02_verify_kc_lakehouse_governance.py
```

Inspect `okf_extension/fulfillment_tables_context.md` to see how partner Iceberg semantics extend Part 2's Git-versioned OKF v0.2 Context Set.

📸 **Capture Screenshot 6 (`docs/images/ss_06_kc_governance_and_view.png`).**

---

## Screenshot Capture Checklist (For `docs/BLOG_POST.md`)

| # | Filename to Save | Console / Output Screen to Capture |
|---|---|---|
| 1 | `docs/images/ss_01_biglake_catalog.png` | `gcloud biglake iceberg catalogs describe` showing `VENDED_CREDENTIALS`, `biglake-service-account`, and `fulfillment` namespace |
| 2 | `docs/images/ss_02_managed_spark_batches.png` | Dataproc Serverless Batches console / logs showing Jobs 1 & 2 succeeded + `v1 -> v2 -> v3` snapshot history |
| 3 | `docs/images/ss_03_pyiceberg_vended_read.png` | Terminal output of `01_pyiceberg_vended_reader.py` showing evolved schema, snapshots, and vended-credential stockout scan |
| 4 | `docs/images/ss_04_bq_pcnt_vip_risk_chart.png` | BigQuery Studio notebook showing 4-part P.C.N.T. VIP risk table + horizontal bar chart |
| 5 | `docs/images/ss_05_bq_time_travel_audit.png` | BigQuery Time Travel comparison showing `CAR-SKYLINE` breached order & VIP revenue-at-risk delta (`v1` vs `current`) |
| 6 | `docs/images/ss_06_kc_governance_and_view.png` | `v_vip_fulfillment_risk` action tiers + `02_verify_kc_lakehouse_governance.py` YAML context output |

---

## Optional Step 7 — Bring Your Own AWS Glue / S3 Federation
If you own an AWS account with Iceberg tables in AWS Glue / S3, see [`optional_aws_federation/README.md`](../optional_aws_federation/README.md) to federate them into BigQuery with zero ETL.

---

## Step 8 — Cleanup (Keep Active If Moving Straight to Part 4!)

> **Part 4 Reminder:** Part 4 (**AlloyDB Lakehouse Federation & Sync**) connects directly to `auraretail_lakehouse` (`USING iceberg`). Leave Project 3 resources running if you are continuing to Part 4 immediately!

To tear down Project 3 resources while preserving `auraretail_ds` and Knowledge Catalog:
```bash
./infra/99_cleanup.sh
```
