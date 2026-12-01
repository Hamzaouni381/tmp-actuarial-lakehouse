"""CLI: python -m tmp_lakehouse.bronze  -> data/raw/*.csv into data/lakehouse/bronze/."""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.bronze.ingest import run_bronze
    from tmp_lakehouse.common.spark import get_spark

    cfg = PipelineConfig()
    counts = run_bronze(get_spark("bronze"), cfg)
    print(f"\nBronze written to {cfg.lakehouse_dir / 'bronze'}:")
    for name, n in counts.items():
        print(f"  {name:<16} {n:>9,} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
