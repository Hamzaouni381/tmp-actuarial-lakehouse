# TMP Actuarial Lakehouse

Migration of a legacy **SAS** actuarial pipeline (Temporary Death insurance) to **PySpark + Delta Lake on Databricks**, validated by non-regression tests against real SAS outputs.

> 🇫🇷 Migration d'une chaîne actuarielle SAS (assurance Temporaire Décès) vers PySpark + Delta Lake sur Databricks, validée par des tests de non-régression contre de vraies sorties SAS.

**Status:** Phase 2 (legacy SAS reference run) done. See [docs/roadmap.md](docs/roadmap.md).

## Quick start
Requirements: Docker Desktop, [uv](https://docs.astral.sh/uv/).

```bash
docker compose build
docker compose run --rm spark pytest -v

# Raw data (written to data/raw/, never committed)
docker compose run --rm spark python -m tmp_lakehouse.generate.mortality   # official INSEE life table
docker compose run --rm spark python -m tmp_lakehouse.generate             # synthetic portfolio, seed 42
```

## Data
A PySpark generator simulates a Temporary Death portfolio (insured, policies, premiums, claims) driven by the official INSEE life table, then injects ~2 % data-quality defects logged in a manifest. See [docs/data_model.md](docs/data_model.md) (FR).

> 🇫🇷 Un générateur PySpark simule un portefeuille Temporaire Décès à partir de la table de mortalité officielle de l'INSEE, puis injecte ~2 % de défauts de qualité, tracés dans un manifeste.

## Stack
Python 3.12 · PySpark 4.1 · Delta Lake 4.1 · Java 17 · Docker · uv · pytest + chispa · ruff · Databricks (Free Edition)
