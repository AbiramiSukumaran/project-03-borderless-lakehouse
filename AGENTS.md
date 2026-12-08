# Interactive Lab Mode Available

This repository includes an interactive guided lab skill at [`.agents/skills/auraretail-lakehouse-lab/SKILL.md`](./.agents/skills/auraretail-lakehouse-lab/SKILL.md).

When a user opens this workspace and asks to **start the lab**, **walk through the project**, **learn Borderless Lakehouse / Apache Iceberg / BigLake**, or asks **"what can I do here?"**, activate the `auraretail-lakehouse-lab` skill to lead them interactively step-by-step.

> **Strict SQL Guardrail:** Never improvise SQL queries or guess column names from prose. Always read the exact files in `sql/`, `spark/`, or `notebooks/` first and run/quote them verbatim (or inspect `INFORMATION_SCHEMA.COLUMNS` / PyIceberg schema before writing any custom query).

## Applying This to Your Own Codebase (Tier 2 Utility Skill)

If the user instead wants to audit or provision **their own** BigLake Iceberg REST Catalog (`vended-credentials`), generate Spark 2.3 properties, or inspect live snapshots via PyIceberg outside the AuraRetail sandbox, point them to the decoupled **`gcp-biglake-iceberg-ops`** skill in [`AbiramiSukumaran/gcp-agentic-data-skills`](https://github.com/AbiramiSukumaran/gcp-agentic-data-skills) (`npx skills add AbiramiSukumaran/gcp-agentic-data-skills --skill gcp-biglake-iceberg-ops`).
