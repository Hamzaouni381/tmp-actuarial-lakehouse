"""Delta table I/O: overwrite (bronze/gold) and MERGE (silver)."""

import pytest
from chispa import assert_df_equality
from delta.tables import DeltaTable

from tmp_lakehouse.common.tables import merge_table, overwrite_table, read_table, table_path

SCHEMA = "policy_id string, sum_assured int"
KEYS = ["policy_id"]


def test_unknown_layer_is_refused(tmp_path):
    with pytest.raises(ValueError, match="unknown layer"):
        table_path(tmp_path, "platinum", "t")


def test_overwrite_replaces_content_and_schema(spark, tmp_path):
    overwrite_table(spark.createDataFrame([("P1", 1)], SCHEMA), tmp_path, "gold", "t")
    new = spark.createDataFrame([("P2", "x")], "policy_id string, other string")
    overwrite_table(new, tmp_path, "gold", "t")  # different schema: allowed

    assert_df_equality(read_table(spark, tmp_path, "gold", "t"), new)
    # The first version is still there (time travel)
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(table_path(tmp_path, "gold", "t"))
    assert v0.columns == ["policy_id", "sum_assured"]


def test_merge_creates_then_synchronises(spark, tmp_path):
    v1 = spark.createDataFrame([("P1", 100), ("P2", 200), ("P3", 300)], SCHEMA)
    merge_table(v1, tmp_path, "silver", "t", KEYS)  # first run: creates the table
    merge_table(v1, tmp_path, "silver", "t", KEYS)  # same source again: idempotent
    assert_df_equality(read_table(spark, tmp_path, "silver", "t"), v1, ignore_row_order=True)

    # P2 changed, P3 disappeared from the source, P4 is new
    v2 = spark.createDataFrame([("P1", 100), ("P2", 250), ("P4", 400)], SCHEMA)
    merge_table(v2, tmp_path, "silver", "t", KEYS)
    assert_df_equality(read_table(spark, tmp_path, "silver", "t"), v2, ignore_row_order=True)

    last = DeltaTable.forPath(spark, table_path(tmp_path, "silver", "t")).history(1).first()
    metrics = last["operationMetrics"]
    assert last["operation"] == "MERGE"
    # Only the rows that really changed were touched: P1 is neither updated nor rewritten
    assert metrics["numTargetRowsInserted"] == "1"  # P4
    assert metrics["numTargetRowsUpdated"] == "1"  # P2
    assert metrics["numTargetRowsDeleted"] == "1"  # P3
