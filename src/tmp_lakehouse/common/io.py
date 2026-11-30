"""File helpers shared by the pipeline."""

import os
import shutil
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame


def write_single_csv(df: DataFrame, path: Path, sort_by: Sequence[str] | None = None) -> None:
    """Write df as ONE sorted CSV file with a header (what a legacy SAS job expects).

    Spark always writes a DIRECTORY of part-files (one per partition, written in
    parallel). For a single file we:
      1. repartition(1)          -> everything in one partition (fine for small data)
      2. sortWithinPartitions    -> stable row order, so the same data = same bytes
      3. write to a temporary directory, then move its only part-file to `path`
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = path.with_name(path.name + ".parts")
    keys = list(sort_by) if sort_by else df.columns
    (
        df.repartition(1)
        .sortWithinPartitions(*keys)
        .write.mode("overwrite")
        .option("header", True)
        # Spark trims leading/trailing spaces on write by default: keep them as-is,
        # otherwise the "whitespace in id" defects would disappear
        .option("ignoreLeadingWhiteSpace", False)
        .option("ignoreTrailingWhiteSpace", False)
        .csv(str(tmp_dir))
    )
    parts = sorted(tmp_dir.glob("part-*.csv"))
    if len(parts) > 1:
        raise RuntimeError(f"expected one part-file in {tmp_dir}, found {len(parts)}")
    if parts:
        os.replace(parts[0], path)
    else:  # empty DataFrame: some Spark versions write no part-file at all
        path.write_text(",".join(df.columns) + "\n", encoding="utf-8")
    shutil.rmtree(tmp_dir)
