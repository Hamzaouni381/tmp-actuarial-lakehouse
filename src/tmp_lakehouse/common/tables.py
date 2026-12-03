"""Read and write lakehouse tables (Delta Lake). The ONLY module that knows where tables live.

Two storage modes, chosen by PipelineConfig.catalog:
  * catalog None (local, Docker) : one Delta directory per table, <lakehouse_dir>/<layer>/<name>
  * catalog set (Databricks)     : Unity Catalog table <catalog>.<layer>.<name>
                                   (one schema per layer: bronze, silver, gold, quality)
The rest of the code never sees the difference.

Three write modes, one per layer:
  * bronze : overwrite  -> each run ingests a full snapshot; Delta history keeps the old ones
  * silver : MERGE      -> upsert on the business key; idempotent re-runs
  * gold   : overwrite  -> aggregates recomputed from scratch
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame, DataFrameWriter, SparkSession

from tmp_lakehouse.common.config import PipelineConfig

LAYERS = ("bronze", "silver", "gold", "quality")  # quality: non-regression reports


def _check_layer(layer: str) -> None:
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}, expected one of {LAYERS}")


def table_path(cfg: PipelineConfig, layer: str, name: str) -> str:
    """Local mode: absolute path of the Delta directory (relative paths are unreliable)."""
    _check_layer(layer)
    return str((cfg.lakehouse_dir / layer / name).resolve())


def table_name(cfg: PipelineConfig, layer: str, name: str) -> str:
    """Unity Catalog mode: three-part name catalog.schema.table."""
    _check_layer(layer)
    return f"{cfg.catalog}.{layer}.{name}"


def location(cfg: PipelineConfig, layer: str) -> str:
    """Where a layer lives, for the run reports."""
    return f"{cfg.catalog}.{layer}" if cfg.catalog else str(cfg.lakehouse_dir / layer)


def read_table(spark: SparkSession, cfg: PipelineConfig, layer: str, name: str) -> DataFrame:
    if cfg.catalog:
        return spark.read.table(table_name(cfg, layer, name))
    return spark.read.format("delta").load(table_path(cfg, layer, name))


def _save(writer: DataFrameWriter, cfg: PipelineConfig, layer: str, name: str) -> None:
    if cfg.catalog:
        writer.saveAsTable(table_name(cfg, layer, name))
    else:
        writer.save(table_path(cfg, layer, name))


def overwrite_table(df: DataFrame, cfg: PipelineConfig, layer: str, name: str) -> None:
    """Replace the whole content (and schema) of a table: a new Delta version."""
    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)  # allow a column change between two runs
    )
    _save(writer, cfg, layer, name)


def merge_table(
    df: DataFrame, cfg: PipelineConfig, layer: str, name: str, keys: Sequence[str]
) -> None:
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
    from delta.tables import DeltaTable  # local: delta-spark; Databricks: built in

    spark = df.sparkSession
    if cfg.catalog:
        target = table_name(cfg, layer, name)
        exists = spark.catalog.tableExists(target)
    else:
        target = table_path(cfg, layer, name)
        exists = DeltaTable.isDeltaTable(spark, target)
    if not exists:  # first run: nothing to merge into
        _save(df.write.format("delta"), cfg, layer, name)
        return

    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    # <=> is the null-safe equality: NULL <=> NULL is true (NULL = NULL is NULL)
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in df.columns if c not in keys)
    table = DeltaTable.forName(spark, target) if cfg.catalog else DeltaTable.forPath(spark, target)
    (
        table.alias("t")
        .merge(df.alias("s"), on)
        .whenMatchedUpdateAll(condition=changed or None)
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )
