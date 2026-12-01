"""Bronze ingestion: faithful text copy + ingestion metadata."""

import pytest
from pyspark.sql import functions as F

from tmp_lakehouse.bronze.ingest import RAW_COLUMNS, ingest_csv

INSURED = RAW_COLUMNS["insured"]


def _write(path, lines):
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_values_are_kept_as_raw_text(spark, tmp_path):
    csv = _write(
        tmp_path / "insured.csv",
        [
            ",".join(INSURED),
            "  I0000101 ,15/03/1985,f,N,NAQ",  # spaces, DD/MM/YYYY date, lowercase sex
            "I0000102,,M,Y,IDF",  # empty birth date
        ],
    )
    df = ingest_csv(spark, csv, INSURED)

    assert all(t == "string" for c, t in df.dtypes if c in INSURED)
    rows = {r["region"]: r for r in df.collect()}
    assert rows["NAQ"]["insured_id"] == "  I0000101 "  # NOT trimmed: silver's job
    assert rows["NAQ"]["birth_date"] == "15/03/1985"  # NOT parsed
    assert rows["NAQ"]["sex"] == "f"  # NOT upper-cased
    assert rows["IDF"]["birth_date"] is None  # empty field -> null (SAS: missing)


def test_metadata_columns(spark, tmp_path):
    csv = _write(tmp_path / "insured.csv", [",".join(INSURED), "I1,1980-01-01,F,N,ARA"])
    df = ingest_csv(spark, csv, INSURED)

    assert df.columns == [*INSURED, "_source_file", "_ingested_at", "_line_seq"]
    row = df.first()
    assert row["_source_file"].endswith("/insured.csv")
    assert row["_ingested_at"] is not None


def test_line_seq_follows_file_order_across_partitions(spark, tmp_path):
    n = 3000
    lines = [",".join(INSURED)] + [f"I{i:07d},1980-01-01,F,N,ARA" for i in range(n)]
    csv = _write(tmp_path / "insured.csv", lines)

    # Tiny splits: force Spark to cut the file into several partitions read in parallel
    spark.conf.set("spark.sql.files.maxPartitionBytes", "8192")
    try:
        df = ingest_csv(spark, csv, INSURED)
        assert df.select(F.spark_partition_id()).distinct().count() > 1
        ordered = [r["insured_id"] for r in df.orderBy("_line_seq").collect()]
        stamps = df.select(F.countDistinct("_ingested_at")).first()[0]
    finally:
        spark.conf.unset("spark.sql.files.maxPartitionBytes")

    assert ordered == [f"I{i:07d}" for i in range(n)]  # sorting by _line_seq = file order
    assert stamps == 1  # one ingestion = one timestamp for every row


def test_a_moved_column_is_refused(spark, tmp_path):
    # sex and birth_date swapped: reading by position would silently mix the two columns
    csv = _write(
        tmp_path / "insured.csv",
        ["insured_id,sex,birth_date,smoker,region", "I1,F,1980-01-01,N,ARA"],
    )
    with pytest.raises(Exception, match=r"(?i)header"):
        ingest_csv(spark, csv, INSURED).collect()
