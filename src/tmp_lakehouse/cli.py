"""Single entry point of the Databricks Job: `tmp-lakehouse <step> [options]`.

Each Job task is a `python_wheel_task` calling this console script with its own step:
    tmp-lakehouse bronze --table insured --catalog workspace --raw-dir /Volumes/...
    tmp-lakehouse silver  --catalog workspace
    tmp-lakehouse gold    --catalog workspace
    tmp-lakehouse quality --catalog workspace --sas-dir /Volumes/...
Locally the defaults (Delta directories under data/lakehouse) apply, as with python -m.
A failing step RAISES, so the task turns red and the next tasks never run.
"""

import argparse
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path

from tmp_lakehouse.common.config import PipelineConfig

STEPS = ("bronze", "silver", "gold", "quality")


class NonRegressionError(RuntimeError):
    """Spark no longer reproduces the SAS reference outputs."""


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tmp-lakehouse")
    parser.add_argument("step", choices=STEPS)
    parser.add_argument("--catalog", help="Unity Catalog name (omit: local Delta directories)")
    parser.add_argument("--raw-dir", type=Path, help="folder of the raw CSV files")
    parser.add_argument("--sas-dir", type=Path, help="folder of the SAS reference outputs")
    parser.add_argument(
        "--table", action="append", help="bronze only: ingest this raw file (repeatable)"
    )
    return parser.parse_args(argv)


def config_from(args: argparse.Namespace) -> PipelineConfig:
    """Defaults of PipelineConfig, overridden by the options actually given."""
    given = {
        "catalog": args.catalog,
        "raw_dir": args.raw_dir,
        "sas_outputs_dir": args.sas_dir,
    }
    return replace(PipelineConfig(), **{k: v for k, v in given.items() if v is not None})


def run_step(spark, step: str, cfg: PipelineConfig, tables: Sequence[str] | None = None) -> str:
    """Run one step and return its report. Raises when the step fails."""
    if step == "bronze":
        from tmp_lakehouse.bronze.ingest import report_bronze, run_bronze

        return report_bronze(run_bronze(spark, cfg, tables), cfg)
    if step == "silver":
        from tmp_lakehouse.silver.build import report_silver, run_silver

        return report_silver(run_silver(spark, cfg), cfg)
    if step == "gold":
        from tmp_lakehouse.gold.run import report_gold, run_gold

        return report_gold(run_gold(spark, cfg), cfg)
    from tmp_lakehouse.quality.non_regression import (
        has_gaps,
        report_non_regression,
        run_non_regression,
    )

    summaries = run_non_regression(spark, cfg)
    report = report_non_regression(summaries)
    if has_gaps(summaries):
        raise NonRegressionError(report)
    return report


def main(argv: Sequence[str] | None = None) -> None:
    from tmp_lakehouse.common.spark import get_spark

    args = parse_args(argv)
    cfg = config_from(args)
    print(run_step(get_spark(f"tmp-lakehouse-{args.step}"), args.step, cfg, args.table))


if __name__ == "__main__":
    main()
