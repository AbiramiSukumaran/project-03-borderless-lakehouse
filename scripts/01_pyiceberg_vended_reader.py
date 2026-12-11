#!/usr/bin/env python3
"""Open-Source Python (PyIceberg) Reader via BigLake Iceberg REST Catalog & Credential Vending.

Demonstrates true multi-engine zero-copy interoperability:
  * Managed Spark wrote & evolved the Apache Iceberg tables (`partner_shipments`,
    `warehouse_inventory`, `carrier_sla_metrics`).
  * BigQuery queries them natively via 4-part P.C.N.T. naming.
  * This standalone OSS Python script reads the EXACT SAME live tables using
    Apache PyIceberg over the standard Iceberg REST Catalog endpoint
    (`https://biglake.googleapis.com/iceberg/v1/restcatalog`) with
    `X-Iceberg-Access-Delegation: vended-credentials` — requiring ZERO direct
    GCS bucket IAM permissions for the end-user analyst!

Usage:
  source .env
  python3 scripts/01_pyiceberg_vended_reader.py
"""

from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import google.auth
import google.auth.transport.requests
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo


def load_dotenv() -> None:
    """Loads repo-root .env into os.environ without overwriting explicit exports."""
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.is_file():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, val = line.split("=", 1)
        key, val = key.strip(), val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if key:
            os.environ.setdefault(key, val)


def get_google_access_token() -> tuple[str, str]:
    credentials, detected_project = google.auth.default(
        scopes=["https://www.googleapis.com/auth/cloud-platform"]
    )
    auth_req = google.auth.transport.requests.Request()
    credentials.refresh(auth_req)
    if not credentials.token:
        raise RuntimeError("Failed to obtain Google OAuth2 access token via ADC.")
    project_id = os.environ.get("PROJECT_ID") or detected_project
    if not project_id:
        raise RuntimeError("Set PROJECT_ID in .env or environment.")
    return credentials.token, project_id


def main() -> None:
    load_dotenv()
    token, project_id = get_google_access_token()
    catalog_id = os.environ.get("LAKEHOUSE_CATALOG_ID", "auraretail_lakehouse")
    namespace = os.environ.get("ICEBERG_NAMESPACE", "fulfillment")
    warehouse_uri = f"bl://projects/{project_id}/catalogs/{catalog_id}"

    print("==> Connecting PyIceberg to BigLake Iceberg REST Catalog (Credential Vending)...")
    print(f"    Endpoint  : https://biglake.googleapis.com/iceberg/v1/restcatalog")
    print(f"    Warehouse : {warehouse_uri}")
    print("    Header    : X-Iceberg-Access-Delegation=vended-credentials")

    catalog = load_catalog(
        catalog_id,
        **{
            "type": "rest",
            "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
            "warehouse": warehouse_uri,
            "token": token,
            "header.x-goog-user-project": project_id,
            "header.X-Iceberg-Access-Delegation": "vended-credentials",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )

    namespaces = catalog.list_namespaces()
    print(f"\n[1/4] Discovered Namespaces: {namespaces}")
    tables = catalog.list_tables(namespace)
    print(f"[2/4] Discovered Tables in `{namespace}`: {tables}")

    # Inspect partner_shipments schema evolution & snapshot history
    shipments_tbl = catalog.load_table((namespace, "partner_shipments"))
    field_names = [f.name for f in shipments_tbl.schema().fields]
    print(f"\n[3/4] Schema Evolution Proof (`{namespace}.partner_shipments`):")
    print(f"      Columns ({len(field_names)}): {', '.join(field_names)}")
    for evolved in ("priority_reroute_eligible", "restock_eta_days"):
        status = "PRESENT (evolved cleanly)" if evolved in field_names else "NOT YET EVOLVED"
        print(f"      - {evolved:26s}: {status}")

    print("\n      Snapshot History (v1 -> Current):")
    snapshots = sorted(shipments_tbl.metadata.snapshots, key=lambda s: s.timestamp_ms)
    for idx, snap in enumerate(snapshots, start=1):
        ts_utc = dt.datetime.fromtimestamp(snap.timestamp_ms / 1000.0, tz=dt.timezone.utc)
        op = snap.summary.operation.value if snap.summary else "unknown"
        print(
            f"      v{idx} | snapshot_id={snap.snapshot_id} | "
            f"committed_at={ts_utc.strftime('%Y-%m-%d %H:%M:%S.%f UTC')} | op={op}"
        )

    if snapshots:
        v1_ts = dt.datetime.fromtimestamp(snapshots[0].timestamp_ms / 1000.0, tz=dt.timezone.utc)
        print("\n      BigQuery Time Travel Audit Hint (paste into sql/02_bq_time_travel_audit.sql):")
        print(f"      FOR SYSTEM_TIME AS OF TIMESTAMP '{v1_ts.strftime('%Y-%m-%d %H:%M:%S.%f UTC')}'")
        print(f"      -- OR: FOR SYSTEM_VERSION AS OF {snapshots[0].snapshot_id}")

    # Live vended-credential PyArrow scan of critical stockout hubs
    print(f"\n[4/4] Live Zero-Copy PyArrow Scan via Vended Credentials (`{namespace}.warehouse_inventory`):")
    inv_tbl = catalog.load_table((namespace, "warehouse_inventory"))
    stockout_arrow = inv_tbl.scan(
        row_filter=EqualTo("stockout_risk_flag", True),
        selected_fields=(
            "warehouse_id",
            "warehouse_name",
            "region",
            "product_category",
            "available_units",
            "reorder_threshold",
        ),
    ).to_arrow()
    df = stockout_arrow.to_pandas().sort_values("available_units")
    print(df.to_string(index=False))

    if "priority_reroute_eligible" in field_names:
        reroute_arrow = shipments_tbl.scan(
            row_filter=EqualTo("priority_reroute_eligible", True),
            selected_fields=("shipment_id", "order_id", "warehouse_id", "carrier_id", "restock_eta_days"),
        ).to_arrow()
        print(f"\n      Active priority-reroute-eligible shipments (ready for Part 4 AlloyDB): {reroute_arrow.num_rows:,}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
