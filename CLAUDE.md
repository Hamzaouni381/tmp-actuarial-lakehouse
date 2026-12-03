# TMP Actuarial Lakehouse

Portfolio project: migrate a legacy SAS actuarial pipeline (Temporary Death insurance, "TMP")
to PySpark + Delta Lake on Databricks, with non-regression tests against real SAS outputs.
Full roadmap: @docs/roadmap.md

## Workflow
- One phase at a time (see roadmap). Each phase starts in Plan mode.
- Explain design choices before implementing them.
- Be direct: one clear recommendation, flag problems first.

## Stack (versions aligned with Databricks serverless)
Python 3.12 · PySpark 4.1.1 (local only, uv group `spark`: the wheel ships no pyspark so Databricks
keeps its own; pinned: delta-spark 4.1 is only compatible up to 4.1.1; 4.1.4 removed a
class that `DeltaTable` needs) · delta-spark 4.1 · Java 17 (inside Docker only; host Java 19 is incompatible) · uv · pytest + chispa · ruff

## Commands (run from the repo root)
- Build image (after changing dependencies): `docker compose build`
- Run tests: `docker compose run --rm spark pytest -v`
- Run a module: `docker compose run --rm spark python -m tmp_lakehouse.<module>`
- Run the whole pipeline (raw CSV → bronze → silver → gold): `docker compose run --rm spark python -m tmp_lakehouse.pipeline`
- Databricks (PowerShell, profile in `~/.databrickscfg`, set `$env:DATABRICKS_CONFIG_PROFILE`):
  `databricks bundle deploy`, then `scripts/upload_landing.ps1` (run by the human: the guard hook
  blocks commands naming the raw folder), then `databricks bundle run tmp_lakehouse`
- Add a dependency: `uv add <pkg>` (dev: `uv add --dev <pkg>`), then rebuild the image
- Spark never runs on Windows directly: always through Docker.

## Code conventions
- Code, comments, commits: English. Learning docs (`docs/`): French. README: bilingual.
- Package layout: `src/tmp_lakehouse/{common,generate,bronze,silver,gold,quality}/`
- Get Spark only via `tmp_lakehouse.common.spark.get_spark()`; never build a SparkSession elsewhere.
- Prefer native `pyspark.sql.functions` over Python UDFs. Explicit schemas, never `inferSchema` in silver/gold.
- Every transformation gets a pytest + chispa test. Tests use the `spark` fixture from `tests/conftest.py`.
- Commit messages: Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`, `test:`).

## Hard rules
- NEVER modify `data/raw/` or `sas_legacy/outputs/` (golden data). Enforced by `.claude/settings.json`
  deny rules and the `.claude/hooks/guard_protected.py` hook.
- Never commit data, secrets (`.env`, `.databrickscfg`) or tokens.
  Single exception: `sas_legacy/outputs/` and `sas_legacy/logs/` ARE committed (small, 100 % synthetic
  SAS reference outputs; CI cannot run SAS, so non-regression needs them in the repo).
- Never invent actuarial reference numbers (e.g. mortality rates): download them from an official source.
- Databricks: use Unity Catalog Volumes, not DBFS root.
