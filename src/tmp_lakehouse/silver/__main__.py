"""CLI: python -m tmp_lakehouse.silver  -> bronze into data/lakehouse/silver/ (needs bronze)."""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.common.spark import get_spark
    from tmp_lakehouse.silver.build import report_silver, run_silver

    cfg = PipelineConfig()
    print("\n" + report_silver(run_silver(get_spark("silver"), cfg), cfg))
    return 0


if __name__ == "__main__":
    sys.exit(main())
