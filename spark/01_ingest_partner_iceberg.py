#!/usr/bin/env python3
"""Managed Service for Apache Spark Job 1: Ingest Partner Logistics Data into Apache Iceberg (Snapshot v1).

Submitted via `gcloud dataproc batches submit pyspark --version=2.3` with BigLake
Iceberg REST Catalog + `GoogleAuthManager` + `X-Iceberg-Access-Delegation=vended-credentials`.

Creates and populates three open Apache Iceberg tables in Cloud Storage managed
atomically by BigLake Metastore:
  1. `<catalog>.<namespace>.warehouse_inventory`
  2. `<catalog>.<namespace>.partner_shipments` (partitioned by `warehouse_id`)
  3. `<catalog>.<namespace>.carrier_sla_metrics`

Prints Snapshot v1 IDs and committed timestamps so Finance & Data Science can
later execute BigQuery Time Travel audits against this exact initial state.
"""

from __future__ import annotations

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest AuraRetail partner CSVs into BigLake Iceberg tables.")
    parser.add_argument("--catalog", required=True, help="Spark Iceberg catalog alias (e.g., auraretail_lakehouse)")
    parser.add_argument("--namespace", default="fulfillment", help="Iceberg namespace (default: fulfillment)")
    parser.add_argument("--staging-prefix", required=True, help="GCS staging prefix (e.g., gs://bucket/staging)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("AuraRetail-P3-Ingest-Partner-Iceberg").getOrCreate()
    cat = args.catalog
    ns = args.namespace
    staging = args.staging_prefix.rstrip("/")

    print(f"==> Ensuring Iceberg namespace exists: {cat}.{ns}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS `{cat}`.`{ns}`")

    # 1. warehouse_inventory
    print("==> Loading warehouse_inventory -> Apache Iceberg (Snapshot v1)...")
    inv_df = (
        spark.read.option("header", "true")
        .csv(f"{staging}/warehouse_inventory.csv")
        .select(
            col("warehouse_id").cast("string"),
            col("warehouse_name").cast("string"),
            col("region").cast("string"),
            col("product_category").cast("string"),
            col("sku_count").cast("int"),
            col("available_units").cast("int"),
            col("reserved_units").cast("int"),
            col("reorder_threshold").cast("int"),
            col("stockout_risk_flag").cast("boolean"),
            to_timestamp(col("last_counted_ts"), "yyyy-MM-dd HH:mm:ss").alias("last_counted_ts"),
        )
    )
    inv_df.writeTo(f"`{cat}`.`{ns}`.warehouse_inventory").using("iceberg").createOrReplace()

    # 2. partner_shipments (partitioned by warehouse_id for regional pruning)
    print("==> Loading partner_shipments -> Apache Iceberg (Snapshot v1)...")
    shp_df = (
        spark.read.option("header", "true")
        .csv(f"{staging}/partner_shipments.csv")
        .select(
            col("shipment_id").cast("string"),
            col("order_id").cast("string"),
            col("warehouse_id").cast("string"),
            col("carrier_id").cast("string"),
            col("promised_days").cast("int"),
            col("actual_delivery_days").cast("int"),
            col("delay_hours").cast("double"),
            col("delivery_status").cast("string"),
            col("sla_breached").cast("boolean"),
            col("shipment_batch_id").cast("string"),
            to_timestamp(col("updated_at"), "yyyy-MM-dd HH:mm:ss").alias("updated_at"),
        )
    )
    (
        shp_df.sortWithinPartitions("warehouse_id", "carrier_id")
        .writeTo(f"`{cat}`.`{ns}`.partner_shipments")
        .using("iceberg")
        .partitionedBy("warehouse_id")
        .createOrReplace()
    )

    # 3. carrier_sla_metrics
    print("==> Loading carrier_sla_metrics -> Apache Iceberg (Snapshot v1)...")
    car_df = (
        spark.read.option("header", "true")
        .csv(f"{staging}/carrier_sla_metrics.csv")
        .select(
            col("carrier_id").cast("string"),
            col("carrier_name").cast("string"),
            col("region").cast("string"),
            col("contract_sla_days").cast("int"),
            col("on_time_rate_pct").cast("double"),
            col("damage_claim_rate_pct").cast("double"),
            col("avg_delay_hours").cast("double"),
            col("penalty_tier").cast("string"),
            col("effective_quarter").cast("string"),
            to_timestamp(col("last_audited_at"), "yyyy-MM-dd HH:mm:ss").alias("last_audited_at"),
        )
    )
    car_df.writeTo(f"`{cat}`.`{ns}`.carrier_sla_metrics").using("iceberg").createOrReplace()

    print("\n=== SNAPSHOT v1 AUDIT SUMMARY ===")
    for table in ("warehouse_inventory", "partner_shipments", "carrier_sla_metrics"):
        fqn = f"`{cat}`.`{ns}`.{table}"
        row_count = spark.table(fqn).count()
        snap = spark.sql(
            f"SELECT snapshot_id, committed_at, operation FROM {fqn}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()[0]
        print(
            f"  {table:22s} | rows={row_count:>7,} | snapshot_id={snap['snapshot_id']} | "
            f"committed_at={snap['committed_at']} | op={snap['operation']}"
        )

    spark.stop()


if __name__ == "__main__":
    main()
