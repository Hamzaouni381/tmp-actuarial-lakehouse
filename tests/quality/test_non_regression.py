"""Non-regression comparator: SAS text parsing, tolerance, row and column gaps."""

from datetime import date
from decimal import Decimal

from tmp_lakehouse.quality.non_regression import _counted, align_sas, compare, summarize

SPARK_SCHEMA = "k string, amount decimal(18,2), ratio double, d date, label string"


def _spark(spark, rows):
    return spark.createDataFrame(rows, SPARK_SCHEMA)


def _sas(spark, rows):
    return spark.createDataFrame(
        rows, "k string, amount string, ratio string, d string, label string"
    )


def _status(result):
    return {r["k"]: (r["status"], list(r["diff_columns"] or [])) for r in result.collect()}


def test_sas_text_is_cast_to_spark_types(spark):
    spk = _spark(spark, [("a", Decimal("1.00"), 0.5, date(2015, 7, 9), "x")])
    sas = align_sas(_sas(spark, [("a", "1", ".", "20278", " ")]), spk)
    row = sas.collect()[0]
    assert row["amount"] == 1.0
    assert row["ratio"] is None  # SAS '.' = missing
    assert row["d"] == date(2015, 7, 9)  # 20278 days after 1960-01-01
    assert row["label"] is None  # blank = missing, as in SAS


def test_negative_sas_date_is_before_1960(spark):
    spk = _spark(spark, [("a", None, None, date(1958, 7, 29), None)])
    sas = align_sas(_sas(spark, [("a", ".", ".", "-521", None)]), spk)
    assert sas.collect()[0]["d"] == date(1958, 7, 29)


def test_double_noise_is_within_tolerance(spark):
    spk = _spark(spark, [("a", Decimal("63076.72"), 0.7861, date(2020, 1, 1), "x")])
    sas = _sas(spark, [("a", "63076.7200000001", "0.786100000000001", "21915", "x")])
    result = compare(align_sas(sas, spk), spk, ["k"])
    assert _status(result) == {"a": ("ok", [])}


def test_real_gap_is_flagged_with_its_column(spark):
    spk = _spark(spark, [("a", Decimal("100.00"), 0.5, date(2020, 1, 1), "x")])
    sas = _sas(spark, [("a", "100.01", "0.5", "21915", "y")])
    result = compare(align_sas(sas, spk), spk, ["k"])
    assert _status(result) == {"a": ("diff", ["amount", "label"])}


def test_rows_on_one_side_only(spark):
    spk = _spark(spark, [("a", None, None, None, None), ("b", None, None, None, None)])
    sas = _sas(spark, [("a", ".", ".", ".", None), ("c", ".", ".", ".", None)])
    result = compare(align_sas(sas, spk), spk, ["k"])
    assert _status(result) == {
        "a": ("ok", []),
        "b": ("only_spark", []),
        "c": ("only_sas", []),
    }
    s = summarize("t", result)
    assert (s["rows_sas"], s["rows_spark"], s["ok"]) == (2, 2, 1)


def test_duplicate_keys_compare_counts(spark):
    sas = spark.createDataFrame(
        [("p", "R1"), ("p", "R1"), ("q", "R2")], "row_id string, reason string"
    )
    spk = spark.createDataFrame(
        [("p", "R1"), ("q", "R2"), ("q", "R2")], "row_id string, reason string"
    )
    keys = ["row_id", "reason"]
    spk_n = _counted(spk, keys)
    result = compare(align_sas(_counted(sas, keys), spk_n), spk_n, keys)
    rows = {r["row_id"]: (r["status"], list(r["diff_columns"])) for r in result.collect()}
    assert rows == {"p": ("diff", ["nb"]), "q": ("diff", ["nb"])}
