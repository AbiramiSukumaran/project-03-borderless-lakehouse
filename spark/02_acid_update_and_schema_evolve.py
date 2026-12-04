#!/usr/bin/env python3
"""Managed Service for Apache Spark Job 2: Day-2 ACID Update & Zero-Downtime Schema Evolution.

Demonstrates how Supply Chain Engineering safely mutates live Apache Iceberg
tables registered in BigLake Metastore while Finance & Data Science continue
querying them concurrently in BigQuery with zero downtime or ETL copies:

  1. ACID UPDATE #1 (`partner_shipments`): Fixes the `BATCH-2026-Q3-C` customs
     timestamp feed glitch for `CAR-SKYLINE`, flipping falsely marked DELAYED
     shipments back to DELIVERED_ON_TIME (`sla_breached = false`, `delay_hours = 0.0`).
  2. ACID UPDATE #2 (`warehouse_inventory`): Records emergency restock (+600 units)
     for `WH-APAC-SIN` Apparel and clears its stockout flag.
  3. Zero-Downtime Schema Evolution (`partner_shipments`): Adds two new columns
     (`priority_reroute_eligible BOOLEAN`, `restock_eta_days INT`) and populates
     them so both BigQuery and Part 4's AlloyDB live storefront can trigger VIP
     priority shipping automatically.
  4. Prints full Snapshot History (`v1 -> v2 -> v3`) with exact snapshot IDs and
     UTC timestamps for Finance's BigQuery Time Travel audit!
"""

from __future__ import annotations

import argparse
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Day-2 ACID updates and Iceberg schema evolution.")
    parser.add_argument("--catalog", required=True, help="Spark Iceberg catalog alias (e.g., auraretail_lakehouse)")
    parser.add_argument("--namespace", default="fulfillment", help="Iceberg namespace (default: fulfillment)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("AuraRetail-P3-ACID-Update-And-Schema-Evolve").getOrCreate()
    cat = args.catalog
    ns = args.namespace
    shp_fqn = f"`{cat}`.`{ns}`.partner_shipments"
    inv_fqn = f"`{cat}`.`{ns}`.warehouse_inventory"

    print("==> Recording Snapshot v1 baseline before Day-2 mutations...")
    before_breaches = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM {shp_fqn} WHERE sla_breached = true"
    ).collect()[0]["cnt"]
    print(f"    Before Day-2 fix -> SLA breached shipments: {before_breaches:,}")

    # Step 1: ACID UPDATE correcting BATCH-2026-Q3-C carrier glitch
    print("==> [ACID UPDATE 1/2] Correcting CAR-SKYLINE telemetry glitch in BATCH-2026-Q3-C...")
    spark.sql(
        f"""
        UPDATE {shp_fqn}
        SET delivery_status = 'DELIVERED_ON_TIME',
            sla_breached = false,
            delay_hours = 0.0,
            actual_delivery_days = promised_days,
            updated_at = current_timestamp()
        WHERE shipment_batch_id = 'BATCH-2026-Q3-C'
          AND carrier_id = 'CAR-SKYLINE'
          AND delivery_status = 'DELAYED'
          AND delay_hours = 36.0
        """
    )

    after_breaches = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM {shp_fqn} WHERE sla_breached = true"
    ).collect()[0]["cnt"]
    print(f"    After Day-2 fix  -> SLA breached shipments: {after_breaches:,} (fixed: {before_breaches - after_breaches:,})")

    # Step 2: ACID UPDATE replenishing WH-APAC-SIN Apparel inventory
    print("==> [ACID UPDATE 2/2] Replenishing WH-APAC-SIN Apparel stock...")
    spark.sql(
        f"""
        UPDATE {inv_fqn}
        SET available_units = available_units + 600,
            stockout_risk_flag = false,
            last_counted_ts = current_timestamp()
        WHERE warehouse_id = 'WH-APAC-SIN'
          AND product_category = 'Apparel'
        """
    )

    # Step 3: Zero-Downtime Iceberg Schema Evolution (idempotent check)
    existing_cols = set(spark.table(shp_fqn).columns)
    if "priority_reroute_eligible" not in existing_cols:
        print("==> [SCHEMA EVOLUTION] Adding priority_reroute_eligible and restock_eta_days...")
        spark.sql(
            f"""
            ALTER TABLE {shp_fqn}
            ADD COLUMNS (
              priority_reroute_eligible BOOLEAN COMMENT 'Eligible for live VIP carrier reroute in Part 4 AlloyDB storefront',
              restock_eta_days INT COMMENT 'Estimated replenishment lead time in days for affected hub'
            )
            """
        )
    else:
        print("==> [SCHEMA EVOLUTION] Evolved columns already exist; populating values...")

    spark.sql(
        f"""
        UPDATE {shp_fqn}
        SET priority_reroute_eligible = (
              sla_breached = true
              AND warehouse_id IN ('WH-EU-FRA', 'WH-APAC-SIN', 'WH-NA-LAX')
            ),
            restock_eta_days = CASE
              WHEN warehouse_id = 'WH-EU-FRA' THEN 4
              WHEN warehouse_id = 'WH-APAC-SIN' THEN 5
              WHEN warehouse_id = 'WH-NA-LAX' THEN 3
              ELSE 1
            END
        """
    )

    print("\n=== FULL SNAPSHOT HISTORY FOR BIGQUERY TIME TRAVEL (partner_shipments) ===")
    snaps = spark.sql(
        f"""
        SELECT snapshot_id, parent_id, committed_at, operation
        FROM {shp_fqn}.snapshots
        ORDER BY committed_at ASC
        """
    ).collect()
    for idx, row in enumerate(snaps, start=1):
        print(
            f"  v{idx} | snapshot_id={row['snapshot_id']} | parent_id={row['parent_id']} | "
            f"committed_at={row['committed_at']} | op={row['operation']}"
        )

    print(
        "\nTIP: Copy the v1 `snapshot_id` (or `committed_at` UTC timestamp) above into "
        "`sql/02_bq_time_travel_audit.sql` to prove the exact Finance VIP Revenue-at-Risk delta!"
    )
    spark.stop()


if __name__ == "__main__":
    main()
