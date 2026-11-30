"""Smoke test: proves Spark + Delta work end to end in the container."""

import os

from chispa import assert_df_equality


def test_delta_roundtrip(spark, tmp_path):
    """Write a tiny DataFrame as a Delta table, read it back, check it."""
    path = str(tmp_path / "smoke_delta")

    # 1. A mini extract of the future `policies` table
    df = spark.createDataFrame(
        [("P001", 100000.0), ("P002", 250000.0), ("P003", 80000.0)],
        schema="policy_id string, sum_assured double",
    )

    # 2. First write -> Delta version 0
    df.write.format("delta").save(path)

    # 3. Read back: same rows, same schema
    reread = spark.read.format("delta").load(path)
    assert_df_equality(reread, df, ignore_row_order=True)

    # 4. Second write (append) -> Delta version 1
    df.write.format("delta").mode("append").save(path)
    assert spark.read.format("delta").load(path).count() == 6

    # 5. Time travel: version 0 still has only the first 3 rows
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(path)
    assert v0.count() == 3

    # 6. Show the transaction log: one JSON file per version
    log_dir = os.path.join(path, "_delta_log")
    log_files = sorted(f for f in os.listdir(log_dir) if f.endswith(".json"))
    print("\n_delta_log:", log_files)
    assert log_files == ["00000000000000000000.json", "00000000000000000001.json"]
