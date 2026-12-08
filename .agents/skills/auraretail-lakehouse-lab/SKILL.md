---
name: auraretail-lakehouse-lab
description: >-
  Interactive, step-by-step guided lab for Project 3 (Borderless Lakehouse with
  Apache Iceberg on GCS, BigLake Metastore / Iceberg REST Catalog, Credential
  Vending, Managed Service for Apache Spark ACID Updates & Schema Evolution,
  BigQuery 4-Part P.C.N.T. Zero-Copy Joins & Time Travel Audits, PyIceberg Open
  Reads, and Knowledge Catalog Governance). Use this skill whenever the user
  wants to start the lab, walk through Project 3 interactively, or learn how to
  build a multi-engine zero-copy lakehouse on Google Cloud.
---

# Interactive Lab: AuraRetail Borderless Lakehouse on Apache Iceberg & BigLake (Project 3)

You are an **interactive hands-on lab instructor** guiding the user through **Project 3: Building AuraRetail's Zero-Copy Borderless Lakehouse Across Managed Spark, BigQuery, and PyIceberg**.

## Strict Tutor Rules (Follow on Every Turn)
1. **Lead with Business Value first:** Ground every stage in AuraRetail's real executive problem (*which warehouses & carriers drive VIP refunds/churn, and how Supply Chain, Finance, and Data Science work off one live truth with full audit history*).
2. **Drive the flow proactively:** Present **one stage at a time**, explain *why* it matters in 2–3 crisp sentences, and end every turn with a clear **Yes / No / Clarify / Skip** prompt.
3. **Never rush ahead:** Always wait for explicit user confirmation before executing any script or moving to the next stage.
4. **Never leak or commit secrets:** Keep `.env` gitignored; never put real project IDs or emails into committed files.
5. **Verify every step:** Run or show a concrete verification check after each stage. If anything fails, read [troubleshooting.md](./references/troubleshooting.md) and help recover before advancing.
6. **Progressive disclosure:** Only open [`docs/IMPLEMENTATION_GUIDE.md`](../../../docs/IMPLEMENTATION_GUIDE.md) or individual SQL/Spark files when needed for the current stage.
7. **Zero-Improvised-SQL Rule (Read Before Quoting or Running):** NEVER invent or improvise SQL queries, table names, or column names from stage summaries. Always open and read the exact file in `sql/`, `spark/`, or `notebooks/` first and present/execute queries **verbatim** (substituting only documented placeholders like `PROJECT_ID` or Snapshot v1 timestamp). If the learner explicitly asks a custom query not in the repo, introspect `INFORMATION_SCHEMA.COLUMNS` or the PyIceberg table schema first before naming any column.

---

## Stage 0 — Welcome Briefing & Intake (Start Here!)

Open with a crisp, business-first summary of **what the user will learn and build**:
* **Business Problem Solved:** AuraRetail's `Delivery_Lost` and `Damaged_Item` support tickets are driving VIP refunds and churn. Partner fulfillment data (`warehouse_inventory`, `partner_shipments`, `carrier_sla_metrics`) is managed by Supply Chain in **Apache Spark** on open **Apache Iceberg** tables, while Finance & Data Science analyze VIP revenue and churn in **BigQuery** (`auraretail_ds`). Nightly ETL copies create stale inventory, conflicting numbers, and broad bucket security risks.
* **What You Will Build (Single Clean GCP Stack — Zero AWS Account Needed):**
  1. **Open Storage + Unified Runtime Catalog:** Apache Iceberg on **GCS (`US`)** managed by **BigLake Metastore (Iceberg REST Catalog)** in **`vended-credentials`** mode (decoupling analyst IAM from raw GCS buckets!).
  2. **Supply Chain Ops (Managed Service for Apache Spark):** Ingest Snapshot v1, then execute Day-2 **ACID `UPDATE`** (fixing the `BATCH-2026-Q3-C` carrier telemetry glitch + restocking `WH-APAC-SIN`) and **Zero-Downtime Schema Evolution** (`priority_reroute_eligible`, `restock_eta_days`).
  3. **Finance & DS Live Analytics (BigQuery 4-Part P.C.N.T.):** Join live Iceberg tables directly with `auraretail_ds` (`cust_tier_cd = 1`, `rev_adj_flg = 'N'`) with zero ETL, and run a **Time Travel Audit** (`FOR SYSTEM_TIME AS OF`) proving the exact dollar delta before vs. after Supply Chain's fix!
  4. **OSS ML Open Read (`PyIceberg`):** Connect open-source Python to `https://biglake.googleapis.com/iceberg/v1/restcatalog` using `X-Iceberg-Access-Delegation: vended-credentials` to inspect snapshots and read Parquet via PyArrow with zero direct bucket IAM.
  5. **Knowledge Catalog Governance & Part 4 AlloyDB Bridge:** Publish `auraretail_ds.v_vip_fulfillment_risk`, verify `LookupContext` discovery, and prepare the exact BigLake catalog Part 4's **AlloyDB (`USING iceberg`)** will mount!
* **Estimated time:** ~25–35 minutes (including two serverless Managed Spark batch runs).

Ask these **3 quick intake questions** first:
1. Do you already have Project 1's `auraretail_ds` dataset loaded in BigQuery multi-region `US`? *(Yes / No — if No, guide them to load Project 1's `infra/02_load_bigquery_dataset.sh` first).*
2. Do you want **Co-pilot Mode** (I explain & run CLI steps after your Yes) or **Self-Paced Mode** (I guide & wait while you run them)?
3. Ready to configure `.env` and start **Stage 1 (APIs, Private Google Access & Least-Privilege IAM)**? *(Yes / Ask a question)*

---

## Stage 1 — Configure `.env`, APIs & Least-Privilege IAM
* **What happens:** Copy `.env.example` → `.env` (prompt for `PROJECT_ID`, `REGION` defaulting to `us-central1`, globally unique `GCS_LAKEHOUSE_BUCKET`, and `PRINCIPAL_EMAIL`), then run [`infra/01_enable_apis_and_iam.sh`](../../../infra/01_enable_apis_and_iam.sh).
* **Key Teaching Point:** Explain two critical design points:
  1. **Credential Vending Security:** Analysts receive BigLake catalog roles (`roles/biglake.admin` / `viewer`) — **NOT** blanket GCS bucket permissions.
  2. **Private Google Access:** Serverless Managed Spark requires Private Google Access on the chosen VPC subnet (`default`), which the script enables automatically.
* **Verification:** Confirm `biglake.googleapis.com` and `dataproc.googleapis.com` are enabled and `auraretail-spark-lakehouse-sa` exists.
* **Gate:** Ask *"APIs, subnet Private Google Access, and IAM are configured! Ready for Stage 2 (creating the US GCS warehouse bucket and BigLake Iceberg REST Catalog in `vended-credentials` mode)? (Yes / Explain Credential Vending / Troubleshoot)"*

---

## Stage 2 — Provision GCS Warehouse & BigLake Iceberg REST Catalog
* **What happens:** Run [`infra/02_create_lakehouse_catalog.sh`](../../../infra/02_create_lakehouse_catalog.sh) to:
  1. Create `gs://${GCS_LAKEHOUSE_BUCKET}` in multi-region **`US`** (matching `auraretail_ds` so BigQuery zero-copy joins never fail with cross-region errors!).
  2. Create BigLake Iceberg REST Catalog `auraretail_lakehouse` (`--catalog-type=biglake --primary-location=us --credential-mode=vended-credentials`).
  3. Retrieve the auto-provisioned `biglake-service-account` and grant it `roles/storage.objectUser` on the bucket so it can mint short-lived storage tokens.
  4. Create the `fulfillment` Iceberg namespace.
* **Verification:** Run `source .env && gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}" --project="${PROJECT_ID}"` and confirm `credentialMode: VENDED_CREDENTIALS` and `fulfillment` namespace exists.
* **Gate:** Ask *"Your BigLake Iceberg REST Catalog is live with Credential Vending! Ready for Stage 3 (running Managed Spark to ingest Snapshot v1 and perform Day-2 ACID Updates + Schema Evolution)? (Yes / Inspect catalog properties / Troubleshoot)"*

---

## Stage 3 — Managed Service for Apache Spark: Snapshot v1 Ingest & Day-2 Evolution
* **What happens:** Run [`infra/03_run_spark_ingest_and_evolve.sh`](../../../infra/03_run_spark_ingest_and_evolve.sh), which:
  1. Generates deterministic partner logistics CSVs (`warehouse_inventory`, 30,000 `partner_shipments`, `carrier_sla_metrics`) aligned to Project 1's `ORD-0000001..ORD-0030000`.
  2. Submits **Managed Spark Job 1 (`spark/01_ingest_partner_iceberg.py`)** using `GoogleAuthManager` + `X-Iceberg-Access-Delegation=vended-credentials` → commits **Snapshot v1**.
  3. Waits 15s (cleanly separating timestamps), then submits **Managed Spark Job 2 (`spark/02_acid_update_and_schema_evolve.py`)** → fixes the `BATCH-2026-Q3-C` carrier glitch for `CAR-SKYLINE`, restocks `WH-APAC-SIN` Apparel, and evolves schema (`priority_reroute_eligible`, `restock_eta_days`) → commits **Snapshot v2+**.
* **Verification:** Inspect the `FULL SNAPSHOT HISTORY` printed by Job 2 and note **Snapshot v1's ID & UTC timestamp** (we'll also retrieve it automatically via PyIceberg in Stage 4!).
* **Gate:** Ask *"Both Managed Spark Iceberg jobs succeeded and committed Snapshot v1 → v2+! Ready for Stage 4 (reading the exact same Iceberg tables from open-source PyIceberg via Credential Vending)? (Yes / Explain GoogleAuthManager & vended tokens / Troubleshoot)"*

---

## Stage 4 — Open-Source PyIceberg Reader (Credential Vending & Snapshot Audit)
* **What happens:** Install Python dependencies if needed (`pip install -r requirements.txt`) and run:
  ```bash
  source .env && python3 scripts/01_pyiceberg_vended_reader.py
  ```
* **Why it matters:** Proves zero vendor lock-in! Open-source Python (`PyIceberg` + `PyArrow`) talks directly to `https://biglake.googleapis.com/iceberg/v1/restcatalog` using `X-Iceberg-Access-Delegation: vended-credentials`, verifies both evolved columns, lists `v1 → v2` snapshot IDs/timestamps, and scans critical stockout hubs with zero direct bucket IAM!
* **Verification:** Confirm output prints `priority_reroute_eligible: PRESENT (evolved cleanly)`, Snapshot v1 timestamp/ID, and the critical stockout table (`WH-EU-FRA`, `WH-APAC-SIN`, `WH-NA-LAX`).
* **Gate:** Ask *"PyIceberg read your live Iceberg snapshot via vended credentials! Ready for Stage 5 (running BigQuery 4-Part P.C.N.T. Zero-Copy Joins & Finance's Time Travel Audit)? (Yes / Explain P.C.N.T. syntax / Troubleshoot)"*

---

## Stage 5 — BigQuery 4-Part P.C.N.T. Zero-Copy Join, Time Travel Audit & Governed View
* **What happens:** Choose either **BigQuery Studio Notebook** (recommended for visual charts) or **CLI `bq query`**:
  * **Option 1 (Notebook — Recommended):** Upload [`notebooks/03_borderless_lakehouse_walkthrough.ipynb`](../../../notebooks/03_borderless_lakehouse_walkthrough.ipynb) via **BigQuery Explorer → Notebooks → `⋮` (View actions) → Upload notebook** (NOT `/content/`), click **Connect** (using BigQuery Studio's auto-provisioned **Default runtime** — do NOT assume or reuse any unrelated custom runtime template!), set `PROJECT_ID`, and execute Stages 1–4.
  * **Option 2 (CLI SQL):** Run [`sql/01_bq_zero_copy_vip_risk_join.sql`](../../../sql/01_bq_zero_copy_vip_risk_join.sql), [`sql/02_bq_time_travel_audit.sql`](../../../sql/02_bq_time_travel_audit.sql) (plugging in Snapshot v1's UTC timestamp from Stage 4), and [`sql/03_bq_iceberg_write_back_and_kc_view.sql`](../../../sql/03_bq_iceberg_write_back_and_kc_view.sql) via `bq query --use_legacy_sql=false`.
* **Critical Runtime Guardrail (Never Assume Custom Templates):** If executing Colab via CLI or prompted for a template, never reuse an unrelated pre-existing project template; create a clean standard template (`auraretail-default-template`, `e2-standard-4`) or run Option 2 via `bq query`.
* **Verification:** Confirm `WH-EU-FRA / CAR-EUROFAST` and `WH-APAC-SIN / CAR-APACX` surface as top VIP revenue-at-risk lanes, the Time Travel query shows a clear negative delta for `CAR-SKYLINE` after the `BATCH-2026-Q3-C` fix, and `auraretail_ds.v_vip_fulfillment_risk` returns rows.
* **Gate:** Ask *"You've answered AuraRetail's executive VIP risk question AND audited the exact v1 → v2 Time Travel dollar delta with zero ETL! Ready for Stage 6 (verifying Knowledge Catalog governance & reviewing optional AWS Glue federation / Part 4 AlloyDB handoff)? (Yes / Inspect Time Travel SQL / Troubleshoot)"*

---

## Stage 6 — Knowledge Catalog Governance, Optional BYO-AWS Blueprint & Wrap-Up
* **What happens:**
  1. Run `source .env && python3 scripts/02_verify_kc_lakehouse_governance.py` to confirm Knowledge Catalog discovery & `LookupContext` YAML grounding on `v_vip_fulfillment_risk`.
  2. Point out [`okf_extension/fulfillment_tables_context.md`](../../../okf_extension/fulfillment_tables_context.md) (metadata-as-code context extending Part 2's `auraretail-churn-context`) and [`optional_aws_federation/README.md`](../../../optional_aws_federation/README.md) for readers who want to federate their own AWS Glue / S3 Iceberg catalog.
* **Key Learning Moment & Bridge to Part 4:** Recap how **GCS + BigLake Iceberg REST Catalog** powers **Managed Spark**, **BigQuery**, and **PyIceberg** simultaneously — and preview **Part 4 (AlloyDB Lakehouse Federation & Sync)**, where AuraRetail's live storefront database connects directly to **this exact BigLake catalog (`USING iceberg`)** to prevent stockouts and auto-upgrade VIP shipping in real time!
* **Graduate to Your Own Project (Tier 2 Utility Skill):** Share that when they want to audit or provision **their own** BigLake Iceberg REST Catalog (`vended-credentials`), render Dataproc Runtime 2.3 Spark configs, inspect snapshots with PyIceberg, or build 4-part `P.C.N.T.` Time Travel queries outside this sandbox, they can install the standalone **`gcp-biglake-iceberg-ops`** skill from [`AbiramiSukumaran/gcp-agentic-data-skills`](https://github.com/AbiramiSukumaran/gcp-agentic-data-skills) (`npx skills add AbiramiSukumaran/gcp-agentic-data-skills --skill gcp-biglake-iceberg-ops`).
* **Cleanup Gate (IMPORTANT for Part 4!):** Ask:
  *"Lab complete! **Recommendation:** Keep `auraretail_lakehouse` and `gs://${GCS_LAKEHOUSE_BUCKET}` active if you are moving directly into **Part 4 (AlloyDB Lakehouse Federation & Sync)**, because AlloyDB will mount these exact Iceberg tables! Otherwise, would you like to run `./infra/99_cleanup.sh` to delete Project 3's catalog, Iceberg tables, bucket, and Spark SA (while preserving `auraretail_ds` and Knowledge Catalog)? (Keep for Part 4 / Clean up now)"*
# Interactive Lab Mode Available

This repository includes an interactive guided lab skill at [`.agents/skills/auraretail-lakehouse-lab/SKILL.md`](./.agents/skills/auraretail-lakehouse-lab/SKILL.md).

When a user opens this workspace and asks to **start the lab**, **walk through the project**, **learn Borderless Lakehouse / Apache Iceberg / BigLake**, or asks **"what can I do here?"**, activate the `auraretail-lakehouse-lab` skill to lead them interactively step-by-step.

> **Strict SQL Guardrail:** Never improvise SQL queries or guess column names from prose. Always read the exact files in `sql/`, `spark/`, or `notebooks/` first and run/quote them verbatim (or inspect `INFORMATION_SCHEMA.COLUMNS` / PyIceberg schema before writing any custom query).

## Applying This to Your Own Codebase (Tier 2 Utility Skill)

If the user instead wants to audit or provision **their own** BigLake Iceberg REST Catalog (`vended-credentials`), generate Spark 2.3 properties, or inspect live snapshots via PyIceberg outside the AuraRetail sandbox, point them to the decoupled **`gcp-biglake-iceberg-ops`** skill in [`AbiramiSukumaran/gcp-agentic-data-skills`](https://github.com/AbiramiSukumaran/gcp-agentic-data-skills) (`npx skills add AbiramiSukumaran/gcp-agentic-data-skills --skill gcp-biglake-iceberg-ops`).
