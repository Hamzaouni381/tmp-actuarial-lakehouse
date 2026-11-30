"""Orchestration: clean portfolio -> defects -> one CSV per table + manifest."""

import json
from dataclasses import asdict
from datetime import date
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from tmp_lakehouse.common.io import write_single_csv
from tmp_lakehouse.generate.config import GENERATED_FILES, GeneratorConfig
from tmp_lakehouse.generate.defects import inject_defects, to_raw_strings
from tmp_lakehouse.generate.portfolio import generate_portfolio


class OutputExistsError(RuntimeError):
    pass


def check_output_dir(out_dir: Path, force: bool) -> None:
    """Refuse to overwrite generated files: SAS reference outputs were built from them."""
    existing = [name for name in GENERATED_FILES if (out_dir / name).exists()]
    if existing and not force:
        raise OutputExistsError(
            f"{out_dir} already contains {existing}. The SAS reference outputs depend on "
            "these files. Re-run with --force only if you really want to regenerate them."
        )


def generate_raw_files(
    spark: SparkSession,
    cfg: GeneratorConfig,
    mortality: DataFrame,
    out_dir: Path,
    force: bool = False,
) -> dict[str, int]:
    """Write insured/policies/premiums/claims CSVs, the defect manifest and run info.

    Returns the number of rows written per file.
    """
    check_output_dir(out_dir, force)
    portfolio = generate_portfolio(spark, cfg, mortality)
    tables = {
        "insured": portfolio.insured,
        "policies": portfolio.policies,
        "premiums": portfolio.premiums,
        "claims": portfolio.claims,
    }

    counts: dict[str, int] = {}
    manifests: list[DataFrame] = []
    for name, clean in tables.items():
        dirty, manifest = inject_defects(to_raw_strings(clean), name, cfg)
        dirty = dirty.cache()  # written AND counted: compute once
        write_single_csv(dirty, out_dir / f"{name}.csv")
        counts[f"{name}.csv"] = dirty.count()
        dirty.unpersist()
        manifests.append(manifest)

    manifest = reduce(DataFrame.unionByName, manifests).cache()
    write_single_csv(manifest, out_dir / "_defects_manifest.csv")
    counts["_defects_manifest.csv"] = manifest.count()

    run_info = {
        "generator": "tmp_lakehouse.generate",
        "config": asdict(cfg),
        "row_counts": counts,
        "defects_by_type": {
            f"{r['table']}.{r['defect_type']}": r["count"]
            for r in manifest.groupBy("table", "defect_type").count().collect()
        },
    }
    # No timestamp on purpose: same seed must give byte-identical files
    (out_dir / "_run_info.json").write_text(
        json.dumps(run_info, indent=2, sort_keys=True, default=_json_default) + "\n",
        encoding="utf-8",
    )
    manifest.unpersist()
    portfolio.simulation.unpersist()
    return counts


def _json_default(value: object) -> str:
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"not JSON serializable: {type(value)}")
