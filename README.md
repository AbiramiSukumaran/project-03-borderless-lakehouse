# Project 3: Borderless Lakehouse on Apache Iceberg, BigLake Metastore & Credential Vending

> **Part 3 of the 5-Part Enterprise Agentic Data Science Series on Google Cloud**
>
> **Series Arc:**
> [Part 1: Gemini Data Science Agent](https://github.com/AbiramiSukumaran/project-01-data-science-agent) → [Part 2: Knowledge Catalog & Context Sets](https://github.com/AbiramiSukumaran/project-02-knowledge-catalog-semantics) → **Part 3: Borderless Lakehouse (This Repo)** → Part 4: AlloyDB Lakehouse Federation & Sync → Part 5: ADK + MCP Toolbox (Java) Multi-Agent Research Graph

![AuraRetail Borderless Lakehouse Architecture](docs/images/borderless_lakehouse_arch.jpg)

## Business Overview

In **Part 1**, AuraRetail predicted VIP churn and forecasted revenue. In **Part 2**, Google Cloud Knowledge Catalog unified business definitions (`cust_tier_cd = 1` = Enterprise VIP, `rev_adj_flg = 'N'` = clean Net Revenue, `FIN-POL-2026-04` refund exception rules).

In **Part 3**, support logs reveal a spike in **`Delivery_Lost`** and **`Damaged_Item`** tickets triggering costly VIP refunds and churn. AuraRetail just onboarded a **regional fulfillment & logistics partner** whose warehouse inventory, shipment tracking, and carrier SLA telemetry are managed by Supply Chain in **Apache Spark** on open **Apache Iceberg** tables—while Finance & Data Science analyze VIP revenue and churn in **BigQuery (`auraretail_ds`)**, and OSS ML engineers work in Python.

This repository delivers a **complete, 100% GCP reproducible implementation** (zero AWS account required) answering the executive question with **zero ETL data movement**:

> *"Which warehouses and carriers are causing VIP delivery delays and stockouts, how much VIP revenue & churn risk is tied to them, and how do Supply Chain, Finance, and Data Science work off the exact same live numbers — with full audit history when shipment records or schemas change?"*

### What You Build & Prove
1. **Open Storage + Unified Runtime Catalog:** Apache Iceberg tables (`warehouse_inventory`, `partner_shipments`, `carrier_sla_metrics`) on **Cloud Storage (`US`)**, governed by **BigLake Metastore (Iceberg REST Catalog)** in **`vended-credentials`** mode (decoupling analyst IAM from raw GCS buckets).
2. **Supply Chain Ops (Managed Service for Apache Spark 2.3):** Connects via `GoogleAuthManager` + `X-Iceberg-Access-Delegation=vended-credentials` to write **Snapshot v1**, then executes Day-2 **ACID `UPDATE`** (fixing a `BATCH-2026-Q3-C` carrier telemetry glitch + restocking `WH-APAC-SIN`) and **Zero-Downtime Schema Evolution** (`priority_reroute_eligible`, `restock_eta_days`).
3. **Finance & Data Science (BigQuery 4-Part P.C.N.T. & Time Travel):** Joins live Iceberg tables (`project.catalog.namespace.table`) straight against `auraretail_ds` using Part 2's governed VIP rules, and runs **BigQuery Time Travel (`FOR SYSTEM_TIME AS OF`)** to prove the exact dollar delta before vs. after Supply Chain's fix.
4. **Open-Source ML Access (`PyIceberg`):** Reads the exact same BigLake Iceberg REST catalog directly from standalone Python + PyArrow using short-lived vended tokens.
5. **Knowledge Catalog Governance & Part 4 Handoff:** Publishes governed view `auraretail_ds.v_vip_fulfillment_risk`, verifies `LookupContext` discovery, includes an **OKF v0.2** extension, and leaves the exact BigLake catalog ready for **Part 4 (AlloyDB `USING iceberg`)**. *(Includes an optional **Bring Your Own AWS Glue / S3** blueprint in `optional_aws_federation/`.)*

![Zero-Copy Multi-Engine Flow: Credential Vending, ACID Updates & Time Travel](docs/images/credential_vending_flow.jpg)

---

## Repository Structure

```text
project-03-borderless-lakehouse/
├── .agents/skills/auraretail-lakehouse-lab/   # Interactive Antigravity guided lab skill + troubleshooting
├── data/
│   └── generate_partner_logistics_data.py     # Zero-dependency generator aligned to Part 1's ORD-0000001..30000
├── infra/
│   ├── 01_enable_apis_and_iam.sh              # APIs, Private Google Access & least-privilege IAM (--condition=None)
│   ├── 02_create_lakehouse_catalog.sh         # US GCS bucket + BigLake Iceberg REST Catalog (vended-credentials)
│   ├── 03_run_spark_ingest_and_evolve.sh      # Submits Managed Spark Jobs 1 (v1) & 2 (ACID update + schema evolve)
│   └── 99_cleanup.sh                          # Safe Project 3 teardown (preserves auraretail_ds & Knowledge Catalog)
├── spark/
│   ├── 01_ingest_partner_iceberg.py           # Managed Spark Job 1: Create & load 3 Iceberg tables (Snapshot v1)
│   └── 02_acid_update_and_schema_evolve.py    # Managed Spark Job 2: Fix BATCH-2026-Q3-C glitch + evolve schema (v2+)
├── sql/
│   ├── 01_bq_zero_copy_vip_risk_join.sql      # BigQuery 4-part P.C.N.T. join with auraretail_ds (FIN-POL-2026-04 VIP)
│   ├── 02_bq_time_travel_audit.sql            # Finance Time Travel audit comparing Snapshot v1 vs current USD risk
│   └── 03_bq_iceberg_write_back_and_kc_view.sql # Governed executive view `auraretail_ds.v_vip_fulfillment_risk`
├── scripts/
│   ├── 01_pyiceberg_vended_reader.py          # OSS PyIceberg client using BigLake REST Catalog + vended credentials
│   └── 02_verify_kc_lakehouse_governance.py   # Knowledge Catalog SearchEntries + LookupContext YAML verification
├── okf_extension/
│   └── fulfillment_tables_context.md          # OKF v0.2 context extension for Part 2's auraretail-churn-context
├── optional_aws_federation/
│   ├── README.md                              # Optional BYO-AWS Glue / S3 cross-cloud federation guide
│   └── setup_aws_glue_federated_catalog.sh    # Verified GA `gcloud biglake` Glue federated catalog script
├── notebooks/
│   └── 03_borderless_lakehouse_walkthrough.ipynb # Complete runnable BigQuery Studio / Colab Enterprise notebook
├── docs/
│   ├── IMPLEMENTATION_GUIDE.md                # Step-by-step runbook + Screenshot Capture Checklist
│   ├── BLOG_POST.md                           # Full publication-ready technical blog post
│   └── images/                                # Architecture, Credential Vending flow, and Before/After diagrams
└── tests/
    └── validate_project.py                    # Zero-dependency automated checks (data, AST, bash -n, SQL, zero-secret)
```

---

## Quickstart (Builds Directly on Project 1's `auraretail_ds`)

```bash
cp .env.example .env
# Edit .env with PROJECT_ID, REGION (us-central1), globally unique GCS_LAKEHOUSE_BUCKET, PRINCIPAL_EMAIL

./infra/01_enable_apis_and_iam.sh
./infra/02_create_lakehouse_catalog.sh
./infra/03_run_spark_ingest_and_evolve.sh

# Test Open-Source PyIceberg via Credential Vending & inspect Snapshot v1 -> v2
pip install -r requirements.txt
source .env && python3 scripts/01_pyiceberg_vended_reader.py
```

Then follow **[`docs/IMPLEMENTATION_GUIDE.md`](docs/IMPLEMENTATION_GUIDE.md)** to run the 4-part P.C.N.T. Zero-Copy Join & Time Travel Audit in **BigQuery Studio** (`notebooks/03_borderless_lakehouse_walkthrough.ipynb`), verify Knowledge Catalog governance (`scripts/02_verify_kc_lakehouse_governance.py`), and capture live console screenshots.

---

## Interactive Guided Lab (Antigravity / Agent Skill)

This repository ships with an **interactive Agent Skill** at [`.agents/skills/auraretail-lakehouse-lab/SKILL.md`](.agents/skills/auraretail-lakehouse-lab/SKILL.md).

1. Clone this repository and open it in **Antigravity** (or Claude Code / Cursor / Codex).
2. Type:
   > **`Start the lab`** *(or: "Walk me through Project 3 interactively")*
3. The agent briefs you on the business narrative & architecture, adapts to Co-pilot or Self-Paced mode, and guides you stage-by-stage with Yes/No confirmations, live verification checks, and built-in troubleshooting.

## Read the Full Technical Blog
See **[`docs/BLOG_POST.md`](docs/BLOG_POST.md)** for the complete business-first technical deep dive grounded in official Google Cloud documentation.

## Local Validation (No Cloud Spend)
```bash
python3 tests/validate_project.py
```

## Security Note
This repository intentionally contains **zero credentials, project IDs, AWS keys, or PII**. All cloud identifiers are parameterized via `.env` (gitignored).
