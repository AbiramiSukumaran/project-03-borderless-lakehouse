---
type: table-context
title: auraretail_lakehouse.fulfillment (Partner Apache Iceberg Tables)
description: >-
  Open Apache Iceberg fulfillment and carrier SLA tables stored in Google Cloud
  Storage and governed via BigLake Metastore (Iceberg REST Catalog) with
  vended-credentials security. Extends AuraRetail's Part 2 `auraretail-churn-context`
  Context Set with cross-engine zero-copy logistics semantics.
sources:
  - project-03-borderless-lakehouse/spark/01_ingest_partner_iceberg.py
  - project-03-borderless-lakehouse/spark/02_acid_update_and_schema_evolve.py
  - project-03-borderless-lakehouse/sql/01_bq_zero_copy_vip_risk_join.sql
verified: "2026-12-04"
---

# Partner Fulfillment Lakehouse Semantics (`auraretail_lakehouse.fulfillment`)

## Architectural Rules for AI Agents & Data Scientists
1. **Zero-Copy 4-Part P.C.N.T. Addressing (BigQuery):** Always query partner Iceberg tables directly using four-part syntax:
   `` `PROJECT_ID.auraretail_lakehouse.fulfillment.<table_name>` `` — never copy them into staging BigQuery tables.
2. **Preserve Part 2 Governed Definitions:** Whenever calculating **Enterprise VIP Revenue-at-Risk**, always enforce Part 2's `FIN-POL-2026-04` rules:
   - `customers.cust_tier_cd = 1` (Enterprise VIP; `3` is Standard)
   - `orders.rev_adj_flg = 'N'` AND `orders.net_amount_usd > 0`
3. **Credential Vending Security:** Analysts and PyIceberg jobs MUST authenticate through BigLake IAM (`roles/biglake.viewer` / `roles/biglake.editor`) with `X-Iceberg-Access-Delegation: vended-credentials`, never via blanket GCS bucket IAM grants.

## Tables & Join Keys

### 1. `partner_shipments` (Partitioned by `warehouse_id`)
- **Primary Join Key:** `partner_shipments.order_id = auraretail_ds.orders.order_id`
- **Key Columns:**
  - `sla_breached` (`BOOL`): `TRUE` when actual delivery exceeded carrier SLA or shipment was lost/damaged.
  - `delivery_status` (`STRING`): `DELIVERED_ON_TIME`, `DELAYED`, `DAMAGED_IN_TRANSIT`, `LOST_IN_TRANSIT`.
  - `shipment_batch_id` (`STRING`): Batch audit tag (`BATCH-2026-Q3-C` had a Snapshot v1 telemetry glitch corrected in Snapshot v2 via Spark ACID `UPDATE`).
  - `priority_reroute_eligible` (`BOOL`, evolved in Snapshot v2): Flags delayed/damaged shipments at constrained hubs for live rerouting in **Part 4 (AlloyDB)**.
  - `restock_eta_days` (`INT`, evolved in Snapshot v2): Expected replenishment lead time in days.

### 2. `warehouse_inventory`
- **Primary Join Key:** `warehouse_inventory.warehouse_id = partner_shipments.warehouse_id AND warehouse_inventory.product_category = auraretail_ds.orders.product_category`
- **Key Columns:**
  - `stockout_risk_flag` (`BOOL`): `TRUE` when `available_units < reorder_threshold`.

### 3. `carrier_sla_metrics`
- **Primary Join Key:** `carrier_sla_metrics.carrier_id = partner_shipments.carrier_id AND carrier_sla_metrics.region = auraretail_ds.orders.region`
- **Key Columns:**
  - `penalty_tier` (`STRING`): `TIER_1_BREACH_WATCH` indicates carriers failing contractual SLA (`CAR-EUROFAST` in Europe, `CAR-APACX` in APAC).
