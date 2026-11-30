# TMP Actuarial Lakehouse

Migration of a legacy **SAS** actuarial pipeline (Temporary Death insurance) to **PySpark + Delta Lake on Databricks**, validated by non-regression tests against real SAS outputs.

> 🇫🇷 Migration d'une chaîne actuarielle SAS (assurance Temporaire Décès) vers PySpark + Delta Lake sur Databricks, validée par des tests de non-régression contre de vraies sorties SAS.

**Status:** Phase 0 (foundations) done. See [docs/roadmap.md](docs/roadmap.md).

## Quick start
Requirements: Docker Desktop, [uv](https://docs.astral.sh/uv/).

```bash
docker compose build
docker compose run --rm spark pytest -v
```

## Stack
Python 3.12 · PySpark 4.1 · Delta Lake 4.1 · Java 17 · Docker · uv · pytest + chispa · ruff · Databricks (Free Edition)
