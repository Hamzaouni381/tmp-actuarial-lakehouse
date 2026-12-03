"""CLI: python -m tmp_lakehouse.gold  -> silver into data/lakehouse/gold/ (needs silver)."""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.common.spark import get_spark
    from tmp_lakehouse.gold.run import report_gold, run_gold

    cfg = PipelineConfig()
    print("\n" + report_gold(run_gold(get_spark("gold"), cfg), cfg))
    return 0


if __name__ == "__main__":
    sys.exit(main())
