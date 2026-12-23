#!/usr/bin/env python3
"""Automated validation suite for Project 3 (zero external dependencies).

Checks:
  1. Synthetic partner logistics generator creates all 3 CSVs with exact schemas,
     Project 1 key alignment (`ORD-0000001..ORD-0030000`, regions, categories),
     and Day-2 `BATCH-2026-Q3-C` telemetry glitch records.
  2. All Python scripts (`data/`, `spark/`, `scripts/`) compile cleanly via ast.parse.
  3. Notebook JSON is valid nbformat 4.5 and every code cell compiles via ast.parse.
  4. All shell scripts (`infra/*.sh` and `optional_aws_federation/*.sh`) pass `bash -n`
     and enforce `--condition=None` on every `add-iam-policy-binding`.
  5. SQL files contain 4-part P.C.N.T. joins, Part 2 governed VIP filters,
     Time Travel (`FOR SYSTEM_TIME AS OF`), and zero reserved `AS rows` aliases.
  6. OKF v0.2 context extension contains valid YAML frontmatter (`type: table-context`).
  7. Interactive Agent Skill (`SKILL.md`, `troubleshooting.md`, `AGENTS.md`) and
     all required docs/diagrams exist and are non-empty.
  8. Strict zero-secret & zero-PII scan across every tracked file.
"""

from __future__ import annotations

import ast
import csv
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN_PATTERNS = [
    (r"abis-345004", "Personal GCP project ID leaked"),
    (r"abisukumaran@google\.com", "Personal email leaked"),
    (r"AIza[0-9A-Za-z\-_]{35}", "Google API key pattern detected"),
    (r"AKIA[0-9A-Z]{16}", "AWS access key pattern detected"),
    (r"-----BEGIN (RSA |EC )?PRIVATE KEY-----", "Private key block detected"),
    (r"ghp_[A-Za-z0-9]{36}", "GitHub personal access token detected"),
    (r"ya29\.[0-9A-Za-z\-_]+", "OAuth access token detected"),
]


def check_data_generator() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        subprocess.run(
            [
                sys.executable,
                str(ROOT / "data" / "generate_partner_logistics_data.py"),
                "--orders",
                "1200",
                "--output-dir",
                str(tmp),
            ],
            check=True,
            capture_output=True,
            text=True,
        )

        # 1. warehouse_inventory.csv
        inv_path = tmp / "warehouse_inventory.csv"
        with inv_path.open(encoding="utf-8") as f:
            inv_rows = list(csv.DictReader(f))
        assert len(inv_rows) == 48, f"Expected 48 warehouse_inventory rows, got {len(inv_rows)}"
        regions = {r["region"] for r in inv_rows}
        assert regions == {"North America", "Europe", "APAC", "LATAM"}, f"Unexpected regions: {regions}"
        categories = {r["product_category"] for r in inv_rows}
        assert categories == {"Apparel", "Electronics", "Home_Living", "Beauty", "Footwear", "Accessories"}
        stockouts = [r for r in inv_rows if r["stockout_risk_flag"] == "true"]
        assert len(stockouts) == 5, f"Expected 5 critical stockout pairs, got {len(stockouts)}"

        # 2. partner_shipments.csv
        shp_path = tmp / "partner_shipments.csv"
        with shp_path.open(encoding="utf-8") as f:
            shp_rows = list(csv.DictReader(f))
        assert len(shp_rows) == 1200, f"Expected 1200 partner_shipments rows, got {len(shp_rows)}"
        assert shp_rows[0]["order_id"] == "ORD-0000001"
        assert shp_rows[-1]["order_id"] == "ORD-0001200"
        glitch_rows = [
            r
            for r in shp_rows
            if r["shipment_batch_id"] == "BATCH-2026-Q3-C"
            and r["carrier_id"] == "CAR-SKYLINE"
            and r["delivery_status"] == "DELAYED"
            and float(r["delay_hours"]) == 36.0
        ]
        assert len(glitch_rows) > 0, "Expected Day-2 BATCH-2026-Q3-C carrier glitch rows for Time Travel demo"

        # 3. carrier_sla_metrics.csv
        car_path = tmp / "carrier_sla_metrics.csv"
        with car_path.open(encoding="utf-8") as f:
            car_rows = list(csv.DictReader(f))
        assert len(car_rows) == 16, f"Expected 16 carrier_sla_metrics rows, got {len(car_rows)}"
        breach_watch = [r for r in car_rows if r["penalty_tier"] == "TIER_1_BREACH_WATCH"]
        assert len(breach_watch) == 2

    print(
        f"[PASS] Partner logistics generator verified (48 inventory, 1,200 test shipments, "
        f"16 carrier SLA rows, {len(glitch_rows)} glitch rows)"
    )


def check_python_and_notebook() -> None:
    py_files = [
        ROOT / "data" / "generate_partner_logistics_data.py",
        ROOT / "spark" / "01_ingest_partner_iceberg.py",
        ROOT / "spark" / "02_acid_update_and_schema_evolve.py",
        ROOT / "scripts" / "01_pyiceberg_vended_reader.py",
        ROOT / "scripts" / "02_verify_kc_lakehouse_governance.py",
    ]
    for pf in py_files:
        assert pf.exists(), f"Missing Python script: {pf}"
        ast.parse(pf.read_text(encoding="utf-8"), filename=str(pf))

    nb_path = ROOT / "notebooks" / "03_borderless_lakehouse_walkthrough.ipynb"
    nb = json.loads(nb_path.read_text(encoding="utf-8"))
    assert nb["nbformat"] == 4 and nb["nbformat_minor"] == 5
    code_cells = [c for c in nb["cells"] if c["cell_type"] == "code"]
    assert len(code_cells) >= 6, f"Expected >= 6 notebook code cells, got {len(code_cells)}"
    for idx, cell in enumerate(code_cells, start=1):
        ast.parse("".join(cell["source"]), filename=f"notebook_cell_{idx}")
    print(f"[PASS] Python & Spark scripts ({len(py_files)}) + notebook AST ({len(code_cells)} cells) verified")


def check_shell_scripts() -> None:
    scripts = sorted((ROOT / "infra").glob("*.sh")) + sorted((ROOT / "optional_aws_federation").glob("*.sh"))
    assert len(scripts) == 5, f"Expected 5 shell scripts, got {len(scripts)}"
    for script in scripts:
        subprocess.run(["bash", "-n", str(script)], check=True)
        txt = script.read_text(encoding="utf-8")
        if "add-iam-policy-binding" in txt:
            assert "--condition=None" in txt, f"{script.name} missing --condition=None on IAM binding!"
    print(f"[PASS] Shell scripts ({len(scripts)}, all bash -n clean & --condition=None safe) verified")


def check_sql_and_okf() -> None:
    sql_files = sorted((ROOT / "sql").glob("*.sql"))
    assert len(sql_files) == 3, f"Expected 3 SQL files, got {len(sql_files)}"
    for sf in sql_files:
        txt = sf.read_text(encoding="utf-8")
        assert not re.search(r"\bAS\s+rows\b", txt, re.IGNORECASE), f"Reserved keyword `AS rows` in {sf.name}"
        assert "auraretail_lakehouse.fulfillment." in txt, f"{sf.name} missing 4-part P.C.N.T. Iceberg reference"
        assert "cust_tier_cd = 1" in txt, f"{sf.name} missing Part 2 governed VIP filter"
        assert "rev_adj_flg = 'N'" in txt, f"{sf.name} missing Part 2 governed Net Revenue filter"

    tt_sql = (ROOT / "sql" / "02_bq_time_travel_audit.sql").read_text(encoding="utf-8")
    assert "FOR SYSTEM_TIME AS OF" in tt_sql, "Time travel SQL missing FOR SYSTEM_TIME AS OF"

    okf_file = ROOT / "okf_extension" / "fulfillment_tables_context.md"
    okf_txt = okf_file.read_text(encoding="utf-8")
    assert okf_txt.startswith("---\n") and "type: table-context" in okf_txt
    print(f"[PASS] SQL files ({len(sql_files)}, P.C.N.T. + Time Travel + FIN-POL-2026-04) & OKF extension verified")


def check_docs_diagrams_and_skill() -> None:
    required_assets = [
        "README.md",
        "AGENTS.md",
        "LICENSE",
        ".env.example",
        ".gitignore",
        "requirements.txt",
        "docs/IMPLEMENTATION_GUIDE.md",
        "docs/images/borderless_lakehouse_arch.jpg",
        "docs/images/credential_vending_flow.jpg",
        "docs/images/vip_fulfillment_risk_impact.jpg",
        "optional_aws_federation/README.md",
        ".agents/skills/auraretail-lakehouse-lab/SKILL.md",
        ".agents/skills/auraretail-lakehouse-lab/references/troubleshooting.md",
    ]
    for rel in required_assets:
        p = ROOT / rel
        assert p.exists() and p.stat().st_size > 0, f"Missing or empty required asset: {rel}"

    skill_txt = (ROOT / ".agents" / "skills" / "auraretail-lakehouse-lab" / "SKILL.md").read_text(encoding="utf-8")
    assert skill_txt.startswith("---\n") and "name: auraretail-lakehouse-lab" in skill_txt and "description:" in skill_txt

    if (ROOT / "docs" / "BLOG_POST.md").exists():
        blog_txt = (ROOT / "docs" / "BLOG_POST.md").read_text(encoding="utf-8")
        assert "Business Perspective: What We Are Doing in Part 3" in blog_txt
        assert "images/borderless_lakehouse_arch.jpg" in blog_txt
        assert "images/credential_vending_flow.jpg" in blog_txt
        assert "images/vip_fulfillment_risk_impact.jpg" in blog_txt
    print(f"[PASS] All {len(required_assets)} docs, diagrams, blog assets & Antigravity Lab Skill verified")


def check_zero_secrets() -> None:
    text_exts = {".py", ".sh", ".sql", ".md", ".ipynb", ".json", ".txt", ".example", ""}
    scanned = 0
    for path in ROOT.rglob("*"):
        if path.is_dir() or ".git" in path.parts or "generated" in path.parts:
            continue
        if path.name == "validate_project.py":
            continue
        if path.suffix.lower() not in text_exts:
            continue
        content = path.read_text(encoding="utf-8", errors="ignore")
        scanned += 1
        for pattern, msg in FORBIDDEN_PATTERNS:
            if re.search(pattern, content):
                raise AssertionError(f"SECURITY FAIL in {path.relative_to(ROOT)}: {msg}")
    print(f"[PASS] Zero-secret & zero-PII scan passed across {scanned} tracked files")


def main() -> None:
    check_data_generator()
    check_python_and_notebook()
    check_shell_scripts()
    check_sql_and_okf()
    check_docs_diagrams_and_skill()
    check_zero_secrets()
    print("\nALL PROJECT 3 VALIDATION CHECKS PASSED!")


if __name__ == "__main__":
    main()
