#!/usr/bin/env python3
"""Deterministic synthetic partner logistics & fulfillment data generator for Project 3.

Uses ONLY the Python standard library (zero external dependencies) so it can run
in Cloud Shell or locally before uploading staging CSVs to GCS for Managed Spark
ingestion into Apache Iceberg tables managed by BigLake Metastore.

Design goals:
  1. Key alignment with Project 1's `auraretail_ds`:
     - Uses the exact same 4 regions: North America, Europe, APAC, LATAM.
     - Uses the exact same 6 product categories: Apparel, Electronics,
       Home_Living, Beauty, Footwear, Accessories.
     - Covers `ORD-0000001` .. `ORD-0030000` so joins against `auraretail_ds.orders`
       achieve 100% deterministic referential coverage.
  2. Built-in root-cause & Day-2 Time Travel story:
     - `WH-EU-FRA` (Frankfurt) and `WH-APAC-SIN` (Singapore) carry critical
       stockout risks in Electronics / Footwear / Apparel.
     - Carriers `CAR-EUROFAST` and `CAR-APACX` exhibit elevated SLA breach,
       `DAMAGED_IN_TRANSIT`, and `LOST_IN_TRANSIT` rates that directly explain
       AuraRetail's VIP support ticket spike.
     - Batch `BATCH-2026-Q3-C` for carrier `CAR-SKYLINE` contains a deliberate
       customs-timestamp telemetry glitch (~600 falsely flagged DELAYED shipments).
       In Day-2 Spark ops (`02_acid_update_and_schema_evolve.py`), Supply Chain
       fixes that batch via an ACID UPDATE, allowing Finance to prove the exact
       before/after VIP revenue-at-risk delta via BigQuery Time Travel!
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

REGIONS = ["North America", "Europe", "APAC", "LATAM"]
CATEGORIES = ["Apparel", "Electronics", "Home_Living", "Beauty", "Footwear", "Accessories"]

WAREHOUSES = [
    ("WH-NA-ORD", "Chicago Midwest Hub", "North America"),
    ("WH-NA-LAX", "Los Angeles Pacific Hub", "North America"),
    ("WH-EU-FRA", "Frankfurt Central Hub", "Europe"),
    ("WH-EU-AMS", "Amsterdam Benelux Hub", "Europe"),
    ("WH-APAC-SIN", "Singapore ASEAN Hub", "APAC"),
    ("WH-APAC-TYO", "Tokyo East Asia Hub", "APAC"),
    ("WH-LATAM-GRU", "Sao Paulo South Hub", "LATAM"),
    ("WH-LATAM-MEX", "Mexico City North Hub", "LATAM"),
]

CARRIERS = [
    ("CAR-EUROFAST", "EuroFast Freight Logistics"),
    ("CAR-APACX", "APAC Express Cargo"),
    ("CAR-SKYLINE", "SkyLine Global Parcel"),
    ("CAR-METROHAUL", "MetroHaul Regional Direct"),
]

# Critical stockout combinations for business storytelling
CRITICAL_STOCKOUT_PAIRS = {
    ("WH-EU-FRA", "Electronics"),
    ("WH-EU-FRA", "Footwear"),
    ("WH-APAC-SIN", "Electronics"),
    ("WH-APAC-SIN", "Apparel"),
    ("WH-NA-LAX", "Electronics"),
}


def generate_partner_data(output_dir: Path, n_orders: int, seed: int) -> None:
    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)
    anchor_ts = datetime(2026, 10, 31, 18, 0, 0)

    # ------------------------------------------------------------------
    # 1. warehouse_inventory.csv (8 hubs x 6 categories = 48 rows)
    # ------------------------------------------------------------------
    inventory_rows = []
    for wh_id, wh_name, region in WAREHOUSES:
        for category in CATEGORIES:
            is_critical = (wh_id, category) in CRITICAL_STOCKOUT_PAIRS
            sku_count = rng.randint(45, 220)
            reorder_threshold = rng.randint(250, 500)
            if is_critical:
                available_units = rng.randint(18, reorder_threshold - 110)
                reserved_units = rng.randint(140, 320)
                stockout_risk_flag = "true"
            else:
                available_units = rng.randint(reorder_threshold + 180, reorder_threshold + 2400)
                reserved_units = rng.randint(60, 260)
                stockout_risk_flag = "false"

            counted_ts = (anchor_ts - timedelta(hours=rng.randint(1, 18))).strftime("%Y-%m-%d %H:%M:%S")
            inventory_rows.append([
                wh_id,
                wh_name,
                region,
                category,
                sku_count,
                available_units,
                reserved_units,
                reorder_threshold,
                stockout_risk_flag,
                counted_ts,
            ])

    # ------------------------------------------------------------------
    # 2. partner_shipments.csv (ORD-0000001 .. ORD-0030000)
    # ------------------------------------------------------------------
    shipments_rows = []
    # Map warehouses to realistic primary carrier profiles
    wh_ids = [w[0] for w in WAREHOUSES]
    wh_weights = [0.22, 0.20, 0.16, 0.12, 0.12, 0.08, 0.06, 0.04]
    batches = ["BATCH-2026-Q3-A", "BATCH-2026-Q3-B", "BATCH-2026-Q3-C"]

    glitch_count = 0
    for seq in range(1, n_orders + 1):
        shipment_id = f"SHP-{seq:07d}"
        order_id = f"ORD-{seq:07d}"
        wh_id = rng.choices(wh_ids, weights=wh_weights, k=1)[0]

        # Choose carrier weighted by hub geography
        if wh_id.startswith("WH-EU"):
            carrier_id = rng.choices(
                ["CAR-EUROFAST", "CAR-SKYLINE", "CAR-METROHAUL"],
                weights=[0.58, 0.28, 0.14],
                k=1,
            )[0]
        elif wh_id.startswith("WH-APAC"):
            carrier_id = rng.choices(
                ["CAR-APACX", "CAR-SKYLINE", "CAR-METROHAUL"],
                weights=[0.60, 0.26, 0.14],
                k=1,
            )[0]
        else:
            carrier_id = rng.choices(
                ["CAR-SKYLINE", "CAR-METROHAUL", "CAR-EUROFAST"],
                weights=[0.52, 0.40, 0.08],
                k=1,
            )[0]

        batch_id = rng.choices(batches, weights=[0.42, 0.38, 0.20], k=1)[0]
        promised_days = 2 if carrier_id in ("CAR-SKYLINE", "CAR-METROHAUL") else 3

        # Deliberate elevated failure risk on CAR-EUROFAST (WH-EU-FRA) & CAR-APACX (WH-APAC-SIN)
        high_risk_lane = (wh_id == "WH-EU-FRA" and carrier_id == "CAR-EUROFAST") or (
            wh_id == "WH-APAC-SIN" and carrier_id == "CAR-APACX"
        )

        # Deliberate telemetry feed glitch in BATCH-2026-Q3-C for CAR-SKYLINE (~10% of that slice)
        if batch_id == "BATCH-2026-Q3-C" and carrier_id == "CAR-SKYLINE" and (seq % 4 == 0):
            delivery_status = "DELAYED"
            actual_days = promised_days + 2
            delay_hours = 36.0
            sla_breached = "true"
            glitch_count += 1
        else:
            roll = rng.random()
            if high_risk_lane:
                if roll < 0.07:
                    delivery_status = "LOST_IN_TRANSIT"
                    actual_days = promised_days + rng.randint(5, 10)
                    delay_hours = round(float((actual_days - promised_days) * 24 + rng.randint(2, 18)), 1)
                    sla_breached = "true"
                elif roll < 0.16:
                    delivery_status = "DAMAGED_IN_TRANSIT"
                    actual_days = promised_days + rng.randint(2, 6)
                    delay_hours = round(float((actual_days - promised_days) * 24 + rng.randint(1, 12)), 1)
                    sla_breached = "true"
                elif roll < 0.38:
                    delivery_status = "DELAYED"
                    actual_days = promised_days + rng.randint(1, 5)
                    delay_hours = round(float((actual_days - promised_days) * 24 + rng.randint(1, 14)), 1)
                    sla_breached = "true"
                else:
                    delivery_status = "DELIVERED_ON_TIME"
                    actual_days = max(1, promised_days - rng.choice([0, 0, 1]))
                    delay_hours = 0.0
                    sla_breached = "false"
            else:
                if roll < 0.012:
                    delivery_status = "LOST_IN_TRANSIT"
                    actual_days = promised_days + rng.randint(4, 8)
                    delay_hours = round(float((actual_days - promised_days) * 24), 1)
                    sla_breached = "true"
                elif roll < 0.032:
                    delivery_status = "DAMAGED_IN_TRANSIT"
                    actual_days = promised_days + rng.randint(1, 4)
                    delay_hours = round(float((actual_days - promised_days) * 24), 1)
                    sla_breached = "true"
                elif roll < 0.095:
                    delivery_status = "DELAYED"
                    actual_days = promised_days + rng.randint(1, 3)
                    delay_hours = round(float((actual_days - promised_days) * 24 + rng.randint(1, 8)), 1)
                    sla_breached = "true"
                else:
                    delivery_status = "DELIVERED_ON_TIME"
                    actual_days = max(1, promised_days - rng.choice([0, 0, 1]))
                    delay_hours = 0.0
                    sla_breached = "false"

        updated_ts = (anchor_ts - timedelta(days=rng.randint(0, 115), hours=rng.randint(0, 23))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        shipments_rows.append([
            shipment_id,
            order_id,
            wh_id,
            carrier_id,
            promised_days,
            actual_days,
            delay_hours,
            delivery_status,
            sla_breached,
            batch_id,
            updated_ts,
        ])

    # ------------------------------------------------------------------
    # 3. carrier_sla_metrics.csv (4 carriers x 4 regions = 16 rows)
    # ------------------------------------------------------------------
    carrier_rows = []
    for carrier_id, carrier_name in CARRIERS:
        for region in REGIONS:
            if (carrier_id == "CAR-EUROFAST" and region == "Europe") or (
                carrier_id == "CAR-APACX" and region == "APAC"
            ):
                contract_sla = 3
                on_time_pct = round(rng.uniform(74.5, 81.2), 2)
                damage_pct = round(rng.uniform(3.8, 6.2), 2)
                avg_delay_hrs = round(rng.uniform(28.0, 44.0), 1)
                penalty_tier = "TIER_1_BREACH_WATCH"
            else:
                contract_sla = 2 if carrier_id in ("CAR-SKYLINE", "CAR-METROHAUL") else 3
                on_time_pct = round(rng.uniform(91.5, 97.4), 2)
                damage_pct = round(rng.uniform(0.4, 1.6), 2)
                avg_delay_hrs = round(rng.uniform(3.2, 11.5), 1)
                penalty_tier = "COMPLIANT"

            carrier_rows.append([
                carrier_id,
                carrier_name,
                region,
                contract_sla,
                on_time_pct,
                damage_pct,
                avg_delay_hrs,
                penalty_tier,
                "2026-Q3",
                anchor_ts.strftime("%Y-%m-%d %H:%M:%S"),
            ])

    def dump_csv(filename: str, header: list[str], rows: list[list]) -> None:
        path = output_dir / filename
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)

    dump_csv(
        "warehouse_inventory.csv",
        [
            "warehouse_id",
            "warehouse_name",
            "region",
            "product_category",
            "sku_count",
            "available_units",
            "reserved_units",
            "reorder_threshold",
            "stockout_risk_flag",
            "last_counted_ts",
        ],
        inventory_rows,
    )
    dump_csv(
        "partner_shipments.csv",
        [
            "shipment_id",
            "order_id",
            "warehouse_id",
            "carrier_id",
            "promised_days",
            "actual_delivery_days",
            "delay_hours",
            "delivery_status",
            "sla_breached",
            "shipment_batch_id",
            "updated_at",
        ],
        shipments_rows,
    )
    dump_csv(
        "carrier_sla_metrics.csv",
        [
            "carrier_id",
            "carrier_name",
            "region",
            "contract_sla_days",
            "on_time_rate_pct",
            "damage_claim_rate_pct",
            "avg_delay_hours",
            "penalty_tier",
            "effective_quarter",
            "last_audited_at",
        ],
        carrier_rows,
    )

    print(f"Generated AuraRetail partner fulfillment staging CSVs in {output_dir}:")
    print(f"  warehouse_inventory.csv : {len(inventory_rows):>8,} rows")
    print(f"  partner_shipments.csv   : {len(shipments_rows):>8,} rows (glitched BATCH-2026-Q3-C rows: {glitch_count:,})")
    print(f"  carrier_sla_metrics.csv : {len(carrier_rows):>8,} rows")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate AuraRetail partner fulfillment staging CSVs for Project 3.")
    parser.add_argument(
        "--orders",
        type=int,
        default=30000,
        help="Number of synthetic shipment rows matching ORD-0000001..ORD-N (default: 30000)",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).resolve().parent / "generated",
        help="Directory for generated staging CSV files",
    )
    args = parser.parse_args()
    generate_partner_data(args.output_dir, args.orders, args.seed)


if __name__ == "__main__":
    main()
