"""Delta table I/O: overwrite (bronze/gold) and MERGE (silver)."""

import pytest
from chispa import assert_df_equality
from delta.tables import DeltaTable

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import (
    location,
    merge_table,
    overwrite_table,
    read_table,
    table_name,
    table_path,
)

SCHEMA = "policy_id string, sum_assured int"
KEYS = ["policy_id"]


@pytest.fixture(params=["path", "catalog"])
def cfg(request, spark, tmp_path):
    """Both storage modes. 'catalog' mode uses Spark's built-in catalog `spark_catalog`
    with the same three-part names (catalog.layer.table) as Unity Catalog on Databricks."""
    if request.param == "path":
        yield PipelineConfig(lakehouse_dir=tmp_path)
        return
    for layer in ("silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{tmp_path / layer}'")
    yield PipelineConfig(lakehouse_dir=tmp_path, catalog="spark_catalog")
    for layer in ("silver", "gold"):
        spark.sql(f"DROP DATABASE IF EXISTS {layer} CASCADE")


def _delta(spark, cfg, layer, name):
    if cfg.catalog:
        return DeltaTable.forName(spark, table_name(cfg, layer, name))
    return DeltaTable.forPath(spark, table_path(cfg, layer, name))


def test_location_names_the_layer():
    assert location(PipelineConfig(catalog="workspace"), "gold") == "workspace.gold"
    assert table_name(PipelineConfig(catalog="workspace"), "silver", "t") == "workspace.silver.t"


def test_unknown_layer_is_refused(cfg):
    with pytest.raises(ValueError, match="unknown layer"):
        table_path(cfg, "platinum", "t")


def test_overwrite_replaces_content_and_schema(spark, cfg):
    overwrite_table(spark.createDataFrame([("P1", 1)], SCHEMA), cfg, "gold", "t")
    new = spark.createDataFrame([("P2", "x")], "policy_id string, other string")
    overwrite_table(new, cfg, "gold", "t")  # different schema: allowed

    assert_df_equality(read_table(spark, cfg, "gold", "t"), new)
    # Two Delta versions: the first one is still there (time travel)
    assert len(_delta(spark, cfg, "gold", "t").history().collect()) == 2
    assert read_table(spark, cfg, "gold", "t").columns == ["policy_id", "other"]


def test_merge_creates_then_synchronises(spark, cfg):
    v1 = spark.createDataFrame([("P1", 100), ("P2", 200), ("P3", 300)], SCHEMA)
    merge_table(v1, cfg, "silver", "t", KEYS)  # first run: creates the table
    merge_table(v1, cfg, "silver", "t", KEYS)  # same source again: idempotent
    assert_df_equality(read_table(spark, cfg, "silver", "t"), v1, ignore_row_order=True)

    # P2 changed, P3 disappeared from the source, P4 is new
    v2 = spark.createDataFrame([("P1", 100), ("P2", 250), ("P4", 400)], SCHEMA)
    merge_table(v2, cfg, "silver", "t", KEYS)
    assert_df_equality(read_table(spark, cfg, "silver", "t"), v2, ignore_row_order=True)

    last = _delta(spark, cfg, "silver", "t").history(1).first()
    metrics = last["operationMetrics"]
    assert last["operation"] == "MERGE"
    # Only the rows that really changed were touched: P1 is neither updated nor rewritten
    assert metrics["numTargetRowsInserted"] == "1"  # P4
    assert metrics["numTargetRowsUpdated"] == "1"  # P2
    assert metrics["numTargetRowsDeleted"] == "1"  # P3
