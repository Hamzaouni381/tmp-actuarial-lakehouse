"""CLI: python -m tmp_lakehouse.bronze  -> data/raw/*.csv into data/lakehouse/bronze/."""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.bronze.ingest import report_bronze, run_bronze
    from tmp_lakehouse.common.spark import get_spark

    cfg = PipelineConfig()
    print("\n" + report_bronze(run_bronze(get_spark("bronze"), cfg), cfg))
    return 0


if __name__ == "__main__":
    sys.exit(main())
