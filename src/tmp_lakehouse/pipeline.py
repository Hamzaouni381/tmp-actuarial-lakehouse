"""CLI: python -m tmp_lakehouse.pipeline  -> bronze -> silver -> gold in ONE command.

Local stand-in for the phase 5 Databricks Job, where each layer becomes a task:
    bronze -> silver -> gold, each task starting only when the previous one succeeded.
Same rule here: if silver fails (e.g. volume control), gold is never computed from bad data.
"""

import sys
from dataclasses import dataclass

from pyspark.sql import SparkSession

from tmp_lakehouse.bronze.ingest import report_bronze, run_bronze
from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.gold.run import report_gold, run_gold
from tmp_lakehouse.silver.build import report_silver, run_silver


@dataclass(frozen=True)
class PipelineResult:
    bronze: dict[str, int]  # rows per raw table
    silver: list[dict]  # volume control rows
    gold: dict[str, object]  # key figures, to compare with the SAS run


def run_pipeline(spark: SparkSession, cfg: PipelineConfig) -> PipelineResult:
    """Run the three layers in order. An exception in one layer stops the next ones."""
    bronze = run_bronze(spark, cfg)
    silver = run_silver(spark, cfg)
    gold = run_gold(spark, cfg)
    return PipelineResult(bronze=bronze, silver=silver, gold=gold)


def report(result: PipelineResult, cfg: PipelineConfig) -> str:
    return "\n\n".join(
        [
            report_bronze(result.bronze, cfg),
            report_silver(result.silver, cfg),
            report_gold(result.gold, cfg),
        ]
    )


def main() -> int:
    from tmp_lakehouse.common.spark import get_spark

    cfg = PipelineConfig()
    result = run_pipeline(get_spark("pipeline"), cfg)
    print("\n" + report(result, cfg))
    return 0


if __name__ == "__main__":
    sys.exit(main())
