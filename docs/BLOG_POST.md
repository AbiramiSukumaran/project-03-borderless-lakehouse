# Building a Borderless Lakehouse on Google Cloud: Zero-Copy Multi-Engine Analytics with Apache Iceberg, BigLake Metastore & Credential Vending

> **Series:** *The Modern Agentic Data Science Stack on Google Cloud* — **Part 3 of 5**
> **Previous Posts:** [Part 1 — Gemini Data Science Agent](https://medium.com/@abidsukumaran/a-day-in-the-life-of-an-agentic-data-scientist-building-end-to-end-churn-revenue-models-with-the-949b79c624d8) · [Part 2 — Knowledge Catalog & Context Sets](https://github.com/AbiramiSukumaran/project-02-knowledge-catalog-semantics)
> **GitHub Companion Repo:** `https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse`
> **Stack:** Apache Iceberg on Cloud Storage (GCS), BigLake Metastore (Apache Iceberg REST Catalog) + Credential Vending, Managed Service for Apache Spark (`GoogleAuthManager`), BigQuery 4-Part P.C.N.T. & Time Travel, PyIceberg (OSS Python), Google Cloud Knowledge Catalog, *(Optional)* BigLake Federated Catalog for AWS Glue / S3

---

## Business Perspective: What We Are Doing in Part 3

### Where AuraRetail Stands Today
* **Part 1:** Predicted which VIP customers are at risk of churning and forecasted regional revenue across North America, Europe, APAC, and LATAM using the Gemini Data Science Agent.
* **Part 2:** Unified business definitions (`cust_tier_cd = 1` = Enterprise VIP, `rev_adj_flg = 'N'` = clean Net Revenue, and `FIN-POL-2026-04` 30-day VIP refund exception rules) inside Google Cloud Knowledge Catalog so analysts and AI agents stop giving conflicting numbers.

### The New Business Event in Part 3
AuraRetail’s support logs show a sharp spike in **`Delivery_Lost`** and **`Damaged_Item`** tickets triggering costly Enterprise VIP refunds and customer churn. To fix fulfillment velocity, AuraRetail just onboarded/acquired a **regional fulfillment & logistics partner** that holds the missing piece of the puzzle: **warehouse inventory, shipment tracking, and carrier SLA delays**.

### The Business Problem
Three teams now need to collaborate on the exact same fulfillment reality, using completely different engines:
* **Supply Chain Engineering** manages partner shipments & warehouse inventory using open **Apache Spark** pipelines (explicitly avoiding proprietary data-warehouse lock-in).
* **Finance & Data Science** analyze VIP orders, refund exposure, and churn inside **BigQuery** (`auraretail_ds`).
* **ML Engineers & Open-Source Analysts** inspect features directly from **Python / open-source tools**.

Copying data back and forth with nightly ETL creates **stale dashboards, conflicting numbers between Supply Chain and Finance, duplicated storage costs, and security sprawl** from granting broad raw bucket access.

![Business Impact: Nightly ETL Silos vs. Borderless Lakehouse](images/vip_fulfillment_risk_impact.jpg)

### The Executive Question We Solve in Part 3
> *"Which warehouses and carriers are causing VIP delivery delays and stockouts, how much VIP revenue & churn risk is tied to them, and how do Supply Chain, Finance, and Data Science work off the **exact same live numbers** — with full audit history when shipment records or schemas change?"*

### Business Value Delivered
1. **One Live Version of Truth (Zero ETL):** Supply Chain updates shipment/inventory tables and Finance/Data Science sees the updated VIP revenue-at-risk immediately — no overnight copy jobs.
2. **Audit-Ready History & Safe Schema Changes:** Finance can audit *"what did our SLA exposure look like before yesterday's carrier batch correction?"* (**Time Travel**), while Supply Chain can add new tracking attributes (like `priority_reroute_eligible` and `restock_eta_days`) without breaking downstream dashboards (**Zero-Downtime Schema Evolution**).
3. **Governed Self-Service:** Analysts only access approved catalog tables via short-lived **Credential Vending** — never raw underlying Cloud Storage buckets.
4. **Sets Up Part 4 (Live Storefront Action):** Once Part 3 identifies high-risk warehouses/SKUs and VIP churn exposure in the open lakehouse, **Part 4 (AlloyDB Lakehouse Federation & Sync)** connects AuraRetail's live checkout & customer-support app directly to those *same* Iceberg tables to prevent stockouts and auto-upgrade VIP shipping in real time.

---

## Supporting Tech Stack (One Clean, Reproducible Architecture)

Instead of stitching together multiple clouds or redundant catalogs, Part 3 uses one cohesive, open-standards **Borderless Lakehouse** stack on Google Cloud:

* **Open Storage:** **Apache Iceberg** tables on **Google Cloud Storage (GCS)** (`warehouse_inventory`, `partner_shipments`, `carrier_sla_metrics`) — pure Parquet + Iceberg metadata with zero vendor lock-in.
* **Unified Runtime Catalog:** **BigLake Metastore (Apache Iceberg REST Catalog)** (`https://biglake.googleapis.com/iceberg/v1/restcatalog`) with **Credential Vending** — providing ACID concurrency across engines and table-level security without blanket GCS bucket permissions.
* **Multi-Engine Zero-Copy:**
  * **Managed Service for Apache Spark** (Supply Chain ingests Snapshot v1, runs Day-2 ACID updates, and evolves schemas)
  * **BigQuery** (Finance & Data Science joins live Iceberg tables with `auraretail_ds` via 4-part P.C.N.T. SQL + runs Time Travel audits)
  * **PyIceberg** (Open-source Python client reading the exact same Iceberg REST catalog via vended credentials)
* **Governance:** Connected into **Google Cloud Knowledge Catalog** (extending Part 2's semantic layer via `LookupContext` and an OKF v0.2 context extension).
* **Optional Add-On (Docs/Script Only):** A *"Bring Your Own AWS Glue / S3"* cross-cloud federation blueprint in [`optional_aws_federation/`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/tree/main/optional_aws_federation) for readers who already own an AWS account.

![AuraRetail Borderless Lakehouse Architecture](images/borderless_lakehouse_arch.jpg)

---

### Two Architectural Questions Every Architect Asks First

#### 1. Wait — if Iceberg lives in GCS, why do we need BigLake Metastore if Part 4's AlloyDB also reads GCS Iceberg?
**GCS is only a hard drive — it is not a transactional catalog.** Every Iceberg write produces a brand-new immutable metadata file (`v1.metadata.json` → `v2.metadata.json`). Without a catalog, concurrent writes from Spark and BigQuery corrupt snapshot pointers, and readers pointing at raw GCS URIs have no atomic isolation, no table-level security, and no automated compaction.

The **BigLake Iceberg REST Catalog** sits *above* GCS as the single atomic traffic controller for **all four engines** — Managed Spark, BigQuery, PyIceberg in **Part 3**, **and** AlloyDB (`USING iceberg`) in **Part 4**. When Supply Chain updates `partner_shipments` in Spark, BigQuery, PyIceberg, and AlloyDB all see the exact same live snapshot automatically.

#### 2. Why keep the core lab on GCS instead of sharing a public AWS S3 bucket?
Two critical real-world facts:
1. **BigQuery Omni and BigLake Cross-Cloud Federation never allow anonymous/public S3 access.** Every reader's GCP project generates a unique Google OIDC subject ID (`sub`) that must be explicitly trusted in an AWS IAM Role policy.
2. **Public S3 buckets expose the bucket owner to unbounded egress bills.**
Using **GCS + BigLake Iceberg REST Catalog** gives every reader a 100% reproducible, zero-AWS-account Borderless Lakehouse — while our optional [`optional_aws_federation/`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/tree/main/optional_aws_federation) blueprint shows the exact GA CLI command (`--catalog-type=federated --federated-catalog-type=glue`) for teams federating their own AWS Glue / S3 estate.

---

## Step 1: Bootstrap APIs, Private Google Access & Least-Privilege IAM

Clone the repo, configure `.env` from `.env.example`, and run [`infra/01_enable_apis_and_iam.sh`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/infra/01_enable_apis_and_iam.sh):

```bash
cp .env.example .env
# Edit .env with PROJECT_ID, REGION (us-central1), globally unique GCS_LAKEHOUSE_BUCKET, PRINCIPAL_EMAIL
./infra/01_enable_apis_and_iam.sh
```

**Two important guardrails baked into this script:**
* **Private Google Access for Managed Spark:** Serverless Dataproc batches run without external IPs, so the script enables Private Google Access on your subnet automatically.
* **No blanket GCS bucket IAM for analysts:** End users receive BigLake catalog roles (`roles/biglake.admin` / `viewer`) — demonstrating how **Credential Vending** eliminates raw bucket sprawl.

---

## Step 2: Provision the BigLake Iceberg REST Catalog with Credential Vending

> **Critical Location Gotcha (Don't Miss This!):** Because Part 1's `auraretail_ds` lives in BigQuery multi-region **`US`**, both your Lakehouse GCS bucket and your BigLake catalog's `--primary-location` **must use `US` / `us`**. That guarantees BigQuery can execute zero-copy 4-part joins between `auraretail_ds` and your open Iceberg tables with zero cross-region errors!

Run [`infra/02_create_lakehouse_catalog.sh`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/infra/02_create_lakehouse_catalog.sh), which creates the `US` bucket, provisions the catalog in **`vended-credentials`** mode, grants the auto-provisioned `biglake-service-account` `roles/storage.objectUser`, and creates the `fulfillment` namespace:

```bash
gcloud biglake iceberg catalogs create "${LAKEHOUSE_CATALOG_ID}" \
  --project="${PROJECT_ID}" \
  --catalog-type=biglake \
  --primary-location="us" \
  --default-location="gs://${GCS_LAKEHOUSE_BUCKET}/warehouse" \
  --credential-mode=vended-credentials
```

```bash
# Retrieve auto-provisioned BigLake service account and grant bucket token-vending rights
CATALOG_SA=$(gcloud biglake iceberg catalogs describe "${LAKEHOUSE_CATALOG_ID}" \
  --project="${PROJECT_ID}" \
  --format="value(biglake-service-account)")

gcloud storage buckets add-iam-policy-binding "gs://${GCS_LAKEHOUSE_BUCKET}" \
  --member="serviceAccount:${CATALOG_SA}" \
  --role="roles/storage.objectUser" \
  --condition=None
```

> 📸 **[Capture Screenshot 1 — `docs/images/ss_01_biglake_catalog.png`]:** *Terminal or Cloud Console view showing `auraretail_lakehouse` in `VENDED_CREDENTIALS` mode, its auto-provisioned `biglake-service-account`, and the `fulfillment` namespace.*

---

## Step 3: Supply Chain Ops on Managed Spark (Snapshot v1 → Day-2 ACID Update & Schema Evolution)

Now let's watch **Supply Chain Engineering** manage live fulfillment data using **Managed Service for Apache Spark** (Dataproc Serverless Runtime **2.3**, which natively bundles Iceberg's `GoogleAuthManager` and `GCSFileIO`)!

![Zero-Copy Multi-Engine Flow: Credential Vending, ACID Updates & Time Travel](images/credential_vending_flow.jpg)

Run [`infra/03_run_spark_ingest_and_evolve.sh`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/infra/03_run_spark_ingest_and_evolve.sh). Under the hood, it connects Spark directly to the BigLake Iceberg REST endpoint with vended credentials:

```bash
gcloud dataproc batches submit pyspark "gs://${GCS_LAKEHOUSE_BUCKET}/scripts/01_ingest_partner_iceberg.py" \
  --project="${PROJECT_ID}" --region="${REGION}" --version="2.3" \
  --properties="\
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}=org.apache.iceberg.spark.SparkCatalog,\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.type=rest,\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog,\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.warehouse=bl://projects/${PROJECT_ID}/catalogs/${LAKEHOUSE_CATALOG_ID},\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO,\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.rest.auth.type=org.apache.iceberg.gcp.auth.GoogleAuthManager,\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.header.x-goog-user-project=${PROJECT_ID},\
spark.sql.catalog.${LAKEHOUSE_CATALOG_ID}.header.X-Iceberg-Access-Delegation=vended-credentials"
```

The script executes two realistic Supply Chain stages separated by 15 seconds:
1. **Job 1 (`spark/01_ingest_partner_iceberg.py` — Snapshot v1):** Loads `warehouse_inventory` (48 hub-category combinations), `partner_shipments` (30,000 orders aligned 1:1 with Part 1's `ORD-0000001..ORD-0030000`, partitioned by `warehouse_id`), and `carrier_sla_metrics` (16 carrier-region contracts). Deliberately includes a realistic customs-timestamp glitch in `BATCH-2026-Q3-C` falsely marking `CAR-SKYLINE` shipments as delayed.
2. **Job 2 (`spark/02_acid_update_and_schema_evolve.py` — Day-2 Snapshot v2+):**
   * Runs an **ACID `UPDATE`** fixing the `BATCH-2026-Q3-C` carrier glitch and replenishing `WH-APAC-SIN` Apparel inventory.
   * Performs **Zero-Downtime Schema Evolution** — adding `priority_reroute_eligible` (`BOOLEAN`) and `restock_eta_days` (`INT`) directly to `partner_shipments` without breaking BigQuery or downstream queries!

> 📸 **[Capture Screenshot 2 — `docs/images/ss_02_managed_spark_batches.png`]:** *Dataproc Serverless (Managed Spark) Batches console or CLI logs showing both jobs succeeding and printing Snapshot `v1 -> v2 -> v3` IDs and UTC timestamps.*

---

## Step 4: Open-Source PyIceberg Reader via Credential Vending (Zero Lock-In Proof)

Before even opening BigQuery, let's prove an open-source ML engineer can read the **exact same live Iceberg tables** from plain Python using **PyIceberg** and short-lived vended credentials — with **zero direct GCS bucket IAM grants**:

```bash
pip install -r requirements.txt
source .env && python3 scripts/01_pyiceberg_vended_reader.py
```

Here is the core open-source catalog handshake inside [`scripts/01_pyiceberg_vended_reader.py`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/scripts/01_pyiceberg_vended_reader.py):

```python
catalog = load_catalog(
    catalog_id,
    **{
        "type": "rest",
        "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
        "warehouse": f"bl://projects/{project_id}/catalogs/{catalog_id}",
        "token": token,
        "header.x-goog-user-project": project_id,
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    },
)
```

In seconds, PyIceberg lists the `fulfillment` tables, confirms `priority_reroute_eligible` and `restock_eta_days` are live, prints the complete **Snapshot v1 → v2 audit trail** (including a copy-pasteable `FOR SYSTEM_TIME AS OF` timestamp for Finance), and scans active stockout hubs (`WH-EU-FRA`, `WH-APAC-SIN`, `WH-NA-LAX`) directly into PyArrow/pandas.

> 📸 **[Capture Screenshot 3 — `docs/images/ss_03_pyiceberg_vended_read.png`]:** *Terminal output of `01_pyiceberg_vended_reader.py` showing evolved schema columns, Snapshot v1 → v2 IDs, and the stockout table scanned via vended credentials.*

---

## Step 5: Finance & Data Science in BigQuery — 4-Part P.C.N.T. Zero-Copy Join & Time Travel Audit

Now switch to **BigQuery Studio**. Upload [`notebooks/03_borderless_lakehouse_walkthrough.ipynb`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/notebooks/03_borderless_lakehouse_walkthrough.ipynb) via **Explorer → Notebooks → `⋮` → Upload notebook** (or run the SQL files in `sql/` directly).

### 1. Answering the Executive VIP Fulfillment Risk Question (Zero ETL!)
BigQuery queries our BigLake Iceberg tables natively using **4-part P.C.N.T. syntax** (`project.catalog.namespace.table`) joined straight against Part 1 & Part 2's governed `auraretail_ds` tables (`cust_tier_cd = 1`, `rev_adj_flg = 'N'`, `net_amount_usd > 0`):

```sql
SELECT
  s.warehouse_id,
  w.warehouse_name,
  s.carrier_id,
  m.penalty_tier,
  COUNT(DISTINCT o.order_id) AS vip_clean_orders,
  COUNTIF(s.sla_breached) AS sla_breached_vip_orders,
  COUNTIF(w.stockout_risk_flag) AS orders_in_stockout_categories,
  COUNTIF(s.priority_reroute_eligible) AS reroute_eligible_orders,
  ROUND(SUM(CASE WHEN s.sla_breached THEN o.net_amount_usd ELSE 0 END), 2) AS vip_revenue_at_risk_usd,
  ROUND(100.0 * AVG(CAST(c.churned AS FLOAT64)), 1) AS cohort_churn_rate_pct
FROM `YOUR_PROJECT_ID.auraretail_ds.orders` AS o
INNER JOIN `YOUR_PROJECT_ID.auraretail_ds.customers` AS c
  ON o.customer_id = c.customer_id
INNER JOIN `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.partner_shipments` AS s
  ON o.order_id = s.order_id
INNER JOIN `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.warehouse_inventory` AS w
  ON s.warehouse_id = w.warehouse_id
 AND o.product_category = w.product_category
LEFT JOIN `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.carrier_sla_metrics` AS m
  ON s.carrier_id = m.carrier_id
 AND o.region = m.region
WHERE c.cust_tier_cd = 1
  AND o.rev_adj_flg = 'N'
  AND o.net_amount_usd > 0
GROUP BY s.warehouse_id, w.warehouse_name, s.carrier_id, m.penalty_tier
ORDER BY vip_revenue_at_risk_usd DESC;
```

Immediately, the root cause jumps off the screen: **`WH-EU-FRA` (Frankfurt) with `CAR-EUROFAST`** and **`WH-APAC-SIN` (Singapore) with `CAR-APACX`** (`TIER_1_BREACH_WATCH`) account for the largest share of Enterprise VIP SLA breaches, stockout-category exposure, and elevated churn!

> 📸 **[Capture Screenshot 4 — `docs/images/ss_04_bq_pcnt_vip_risk_chart.png`]:** *BigQuery Studio notebook displaying the 4-part P.C.N.T. zero-copy join results and the VIP Revenue-at-Risk horizontal bar chart.*

### 2. Finance's Audit-Ready Time Travel Proof (`Snapshot v1` vs. `Current`)
Remember Supply Chain's Day-2 fix on `BATCH-2026-Q3-C`? Because Apache Iceberg preserves immutable snapshots inside BigLake Metastore, Finance doesn't have to trust an email saying *"we fixed the numbers"* — they run a live **Time Travel comparison** in BigQuery ([`sql/02_bq_time_travel_audit.sql`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/sql/02_bq_time_travel_audit.sql)):

```sql
FROM `YOUR_PROJECT_ID.auraretail_lakehouse.fulfillment.partner_shipments`
  FOR SYSTEM_TIME AS OF TIMESTAMP 'SNAPSHOT_V1_TIMESTAMP' AS s
```

The diff table immediately isolates `CAR-SKYLINE` showing the exact drop in breached VIP orders and **VIP Revenue-at-Risk USD** after Supply Chain's ACID update — while `CAR-EUROFAST` and `CAR-APACX` remain untouched, confirming genuine carrier SLA failures rather than data glitches!

> 📸 **[Capture Screenshot 5 — `docs/images/ss_05_bq_time_travel_audit.png`]:** *BigQuery Time Travel audit comparison table proving the exact `v1` vs. `current` breached orders and dollar delta for `CAR-SKYLINE`.*

---

## Step 6: Extending Knowledge Catalog Governance (and Optional Cross-Cloud AWS Glue)

Finally, we materialize the governed executive view `auraretail_ds.v_vip_fulfillment_risk` ([`sql/03_bq_iceberg_write_back_and_kc_view.sql`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/sql/03_bq_iceberg_write_back_and_kc_view.sql)) and verify that Part 2's **Knowledge Catalog** discovers and serves its semantic YAML context via `LookupContext`:

```bash
source .env && python3 scripts/02_verify_kc_lakehouse_governance.py
```

We also ship [`okf_extension/fulfillment_tables_context.md`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/okf_extension/fulfillment_tables_context.md) so teams using Part 2's **Open Knowledge Format (OKF v0.2)** can version-control partner Iceberg join keys and SLA caveats right inside `auraretail-churn-context`.

> 📸 **[Capture Screenshot 6 — `docs/images/ss_06_kc_governance_and_view.png`]:** *Governed `v_vip_fulfillment_risk` action-tier summary (`CRITICAL_REROUTE_AND_RESTOCK`) alongside Knowledge Catalog `LookupContext` YAML verification.*

### Optional Add-On: Have Your Own AWS Glue / S3 Estate?
If your enterprise also maintains Apache Iceberg tables in **Amazon S3 / AWS Glue**, check [`optional_aws_federation/setup_aws_glue_federated_catalog.sh`](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse/blob/main/optional_aws_federation/setup_aws_glue_federated_catalog.sh) — it uses the exact same GA `gcloud biglake iceberg catalogs create` command with `--catalog-type=federated --federated-catalog-type=glue --cross-cloud-cache=enabled` to bring your AWS tables into BigQuery's 4-part namespace with zero ETL.

---

## Wrapping Up Part 3 — And Bridging Directly into Part 4

With **Apache Iceberg + BigLake Metastore (Iceberg REST Catalog) + Credential Vending**:
* **Supply Chain (Managed Spark)**, **Finance & Data Science (BigQuery)**, and **OSS ML Engineers (PyIceberg)** operate on **one live, open, zero-copy version of truth**.
* **ACID updates, Time Travel audits, and zero-downtime schema evolution** work seamlessly across engines.
* **Analysts never touch raw GCS bucket IAM**, while **Knowledge Catalog** keeps semantics consistent for both humans and AI agents.

👉 **Coming in Part 4 (AlloyDB Lakehouse Federation & Sync):** Analytics has diagnosed the exact problem — `WH-EU-FRA` and `WH-APAC-SIN` stockouts and `CRITICAL_REROUTE_AND_RESTOCK` VIP orders. Next, we bring this **exact BigLake Apache Iceberg catalog** into AuraRetail's live transactional storefront database on **AlloyDB for PostgreSQL** (`USING iceberg` + Columnar Engine, BigQuery Federation, and AlloyDB Sync) so live checkout and customer-support apps act on lakehouse risk signals in milliseconds!

---

## Official Documentation References
1. [Google Cloud Lakehouse & BigLake Overview](https://docs.cloud.google.com/lakehouse/docs/introduction)
2. [BigLake Metastore (Iceberg REST Catalog) Quickstart & Architecture](https://docs.cloud.google.com/bigquery/docs/blms-overview)
3. [Use the BigLake Iceberg REST Catalog with Apache Spark & Credential Vending](https://docs.cloud.google.com/bigquery/docs/blms-use-spark)
4. [Query BigLake Apache Iceberg Tables in BigQuery (4-Part P.C.N.T. & Time Travel)](https://docs.cloud.google.com/bigquery/docs/iceberg-tables)
5. [Set Up a Cross-Cloud Lakehouse (Federated Catalogs for AWS Glue, Unity Catalog, Snowflake)](https://docs.cloud.google.com/lakehouse/docs/set-up-cross-cloud-lakehouse)
6. [Managed Service for Apache Spark (Dataproc Serverless) Runtime Versions](https://docs.cloud.google.com/dataproc-serverless/docs/concepts/versions/dataproc-serverless-versions)
7. [Google Cloud Knowledge Catalog & `LookupContext` API](https://docs.cloud.google.com/knowledge-catalog/docs/retrieve-data-context)
