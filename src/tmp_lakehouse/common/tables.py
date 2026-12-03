"""Read and write lakehouse tables (Delta Lake). The ONLY module that knows where tables live.

Locally : one Delta directory per table, <lakehouse_dir>/<layer>/<name>.
Phase 5 : Unity Catalog names <catalog>.<layer>.<name>; only this module will change.

Three write modes, one per layer:
  * bronze : overwrite  -> each run ingests a full snapshot; Delta history keeps the old ones
  * silver : MERGE      -> upsert on the business key; idempotent re-runs
  * gold   : overwrite  -> aggregates recomputed from scratch
"""

from collections.abc import Sequence
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

LAYERS = ("bronze", "silver", "gold", "quality")  # quality: non-regression reports


def table_path(root: Path, layer: str, name: str) -> str:
    """Absolute path of a Delta table (Spark resolves relative paths unreliably)."""
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}, expected one of {LAYERS}")
    return str((root / layer / name).resolve())


def read_table(spark: SparkSession, root: Path, layer: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(table_path(root, layer, name))


def overwrite_table(df: DataFrame, root: Path, layer: str, name: str) -> None:
    """Replace the whole content (and schema) of a table: a new Delta version."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)  # allow a column change between two runs
        .save(table_path(root, layer, name))
    )


def merge_table(df: DataFrame, root: Path, layer: str, name: str, keys: Sequence[str]) -> None:
    """Synchronise the table with `df` using a Delta MERGE on the business key.

    MERGE INTO target t USING source s ON t.key = s.key
      WHEN MATCHED AND <a column changed>  THEN UPDATE SET *   -- changed rows
      WHEN NOT MATCHED                     THEN INSERT *       -- new rows
      WHEN NOT MATCHED BY SOURCE           THEN DELETE         -- rows gone from the source

    Result: the table equals `df`, but only the rows that really changed are rewritten,
    and DESCRIBE HISTORY shows how many rows were inserted / updated / deleted.
    Re-running with the same source changes nothing (idempotent).
    `df` must have ONE row per key (deduplicated before: MERGE fails otherwise).
    """
    path = table_path(root, layer, name)
    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)  # first run: nothing to merge into
        return

    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    # <=> is the null-safe equality: NULL <=> NULL is true (NULL = NULL is NULL)
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in df.columns if c not in keys)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), on)
        .whenMatchedUpdateAll(condition=changed or None)
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )
