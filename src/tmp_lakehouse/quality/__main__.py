"""CLI: python -m tmp_lakehouse.quality  -> compare every SAS output with Spark (needs gold).

Exit code 1 when a gap is found: a scheduler (CI, Databricks Job) sees the failure.
"""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.common.spark import get_spark
    from tmp_lakehouse.quality.non_regression import (
        has_gaps,
        report_non_regression,
        run_non_regression,
    )

    summaries = run_non_regression(get_spark("quality"), PipelineConfig())
    print("\n" + report_non_regression(summaries))
    return 1 if has_gaps(summaries) else 0


if __name__ == "__main__":
    sys.exit(main())
