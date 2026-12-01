"""CLI: python -m tmp_lakehouse.silver  -> bronze into data/lakehouse/silver/ (needs bronze)."""

import sys

from tmp_lakehouse.common.config import PipelineConfig


def main() -> int:
    from tmp_lakehouse.common.spark import get_spark
    from tmp_lakehouse.silver.build import run_silver

    cfg = PipelineConfig()
    volumes = run_silver(get_spark("silver"), cfg)
    print(f"\nSilver written to {cfg.lakehouse_dir / 'silver'}. Volume control:")
    print(f"  {'table':<10} {'nb_lus':>9} {'nb_rejetes':>11} {'nb_retenus':>11} {'ecart':>6}")
    for v in volumes:
        print(
            f"  {v['table']:<10} {v['nb_lus']:>9,} {v['nb_rejetes']:>11,} "
            f"{v['nb_retenus']:>11,} {v['ecart']:>6}"
        )
    print(f"  total rejects: {sum(v['nb_rejetes'] for v in volumes):,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
