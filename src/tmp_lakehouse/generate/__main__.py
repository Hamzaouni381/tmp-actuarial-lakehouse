"""CLI: python -m tmp_lakehouse.generate [--seed 42] [--n-insured 10000] [--force]

Prerequisite: data/raw/mortality_table.csv (python -m tmp_lakehouse.generate.mortality).
"""

import argparse
import sys
from pathlib import Path

from tmp_lakehouse.generate.config import MORTALITY_FILE, RAW_DIR, GeneratorConfig
from tmp_lakehouse.generate.run import OutputExistsError, generate_raw_files


def main() -> int:
    defaults = GeneratorConfig()
    parser = argparse.ArgumentParser(prog="python -m tmp_lakehouse.generate")
    parser.add_argument("--seed", type=int, default=defaults.seed)
    parser.add_argument("--n-insured", type=int, default=defaults.n_insured)
    parser.add_argument("--out", type=Path, default=RAW_DIR, help="output directory")
    parser.add_argument("--force", action="store_true", help="overwrite existing files")
    args = parser.parse_args()

    mortality_path = args.out / MORTALITY_FILE
    if not mortality_path.exists():
        print(
            f"Missing {mortality_path}. Run first: python -m tmp_lakehouse.generate.mortality",
            file=sys.stderr,
        )
        return 1

    # Imported here so that --help answers instantly, without starting the JVM
    from tmp_lakehouse.common.spark import get_spark
    from tmp_lakehouse.generate.mortality import read_mortality

    cfg = GeneratorConfig(seed=args.seed, n_insured=args.n_insured)
    spark = get_spark("generate")
    try:
        counts = generate_raw_files(
            spark, cfg, read_mortality(spark, mortality_path), args.out, args.force
        )
    except OutputExistsError as err:
        print(err, file=sys.stderr)
        return 1

    print(f"\nGenerated in {args.out} (seed={cfg.seed}, n_insured={cfg.n_insured}):")
    for name, n in counts.items():
        print(f"  {name:<24} {n:>9,} rows")
    print(f"  {'_run_info.json':<24} (parameters + defects by type)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
