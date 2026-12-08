#!/usr/bin/env python3
"""Knowledge Catalog Governance Verification for AuraRetail's Borderless Lakehouse.

Demonstrates how Part 3's Borderless Lakehouse connects seamlessly back into
Part 2's Google Cloud Knowledge Catalog semantic plane:
  1. Searches Knowledge Catalog (`dataplex.googleapis.com/v1`) for AuraRetail's
     newly created BigLake catalog / governed view (`v_vip_fulfillment_risk`).
  2. Calls `LookupContext` (`format=yaml`) on `auraretail_ds.v_vip_fulfillment_risk`
     so Gemini agents and downstream tools receive unified, permission-checked
     context spanning BOTH native BigQuery tables and open Apache Iceberg tables.

Usage:
  source .env
  python3 scripts/02_verify_kc_lakehouse_governance.py
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import google.auth
import google.auth.transport.requests
import requests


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


def get_auth_headers(project_id: str) -> dict[str, str]:
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    credentials.refresh(google.auth.transport.requests.Request())
    return {
        "Authorization": f"Bearer {credentials.token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "x-goog-user-project": project_id,
    }


def main() -> None:
    load_dotenv()
    project_id = os.environ.get("PROJECT_ID")
    if not project_id:
        raise RuntimeError("Set PROJECT_ID in .env or environment.")

    bq_dataset = os.environ.get("BQ_DATASET", "auraretail_ds")
    catalog_id = os.environ.get("LAKEHOUSE_CATALOG_ID", "auraretail_lakehouse")
    headers = get_auth_headers(project_id)

    print("==> [1/2] Searching Knowledge Catalog for Project 3 Lakehouse & Executive View entries...")
    search_url = f"https://dataplex.googleapis.com/v1/projects/{project_id}/locations/global:searchEntries"
    search_resp = requests.post(
        search_url,
        headers=headers,
        json={"query": f"v_vip_fulfillment_risk OR {catalog_id}", "pageSize": 10},
        timeout=30,
    )
    if search_resp.ok:
        results = search_resp.json().get("results", [])
        print(f"    Found {len(results)} catalog entries:")
        for item in results[:10]:
            entry = item.get("dataplexEntry", {})
            print(f"    - {entry.get('name', 'unknown')} (type={entry.get('entryType', 'unknown')})")
    else:
        print(f"    Search returned HTTP {search_resp.status_code}: {search_resp.text[:300]}")

    print("\n==> [2/2] Calling Knowledge Catalog LookupContext API on `v_vip_fulfillment_risk`...")
    lookup_url = f"https://dataplex.googleapis.com/v1/projects/{project_id}/locations/us:lookupContext"
    view_entry = (
        f"projects/{project_id}/locations/us/entryGroups/@bigquery/entries/"
        f"bigquery.googleapis.com/projects/{project_id}/datasets/{bq_dataset}/tables/v_vip_fulfillment_risk"
    )
    lookup_resp = requests.post(
        lookup_url,
        headers=headers,
        json={
            "resources": [view_entry],
            "options": {"format": "yaml", "context_budget": "4000"},
        },
        timeout=30,
    )
    if lookup_resp.ok:
        payload = lookup_resp.json()
        ctx = payload.get("context", "")
        if ctx:
            print("    Grounded YAML context returned:\n")
            print(ctx[:2000])
        else:
            print("    LookupContext returned empty payload (make sure sql/03_bq_iceberg_write_back_and_kc_view.sql ran first).")
    else:
        print(f"    LookupContext returned HTTP {lookup_resp.status_code}: {lookup_resp.text[:300]}")

    print(
        "\nTIP: Copy `okf_extension/fulfillment_tables_context.md` into Part 2's `okf_bundle/` "
        "to version-control partner Iceberg semantics inside `auraretail-churn-context`!"
    )


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
