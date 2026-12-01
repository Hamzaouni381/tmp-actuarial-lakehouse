"""CLI: python -m tmp_lakehouse.gold  -> silver into data/lakehouse/gold/ (needs silver)."""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.common.spark import get_spark
    from tmp_lakehouse.gold.run import run_gold

    cfg = PipelineConfig()
    figures = run_gold(get_spark("gold"), cfg)
    print(f"\nGold written to {cfg.lakehouse_dir / 'gold'}. Key figures:")
    for name, value in figures.items():
        print(f"  {name:<24} {value:>18,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
