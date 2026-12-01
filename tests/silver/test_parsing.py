"""Value parsers: SAS semantics (blank = missing, bad value = missing, never a crash)."""

from datetime import date
from decimal import Decimal

import pytest
from chispa import assert_column_equality
from pyspark.sql import functions as F

from tmp_lakehouse.silver.parsing import clean_str, parse_amount, parse_date


def test_clean_str_blank_is_missing(spark):
    rows = [("  a ", "a"), ("", None), ("   ", None), (None, None)]
    df = spark.createDataFrame(rows, "raw string, expected string").withColumn(
        "got", clean_str(F.col("raw"))
    )
    assert_column_equality(df, "got", "expected")


def test_parse_date_both_formats(spark):
    rows = [
        ("2024-03-15", date(2024, 3, 15)),
        ("15/03/2024", date(2024, 3, 15)),  # recovered DD/MM/YYYY
        (" 2024-03-15 ", date(2024, 3, 15)),
        ("2024-02-30", None),  # impossible date -> missing, no error
        ("15/13/2024", None),
        ("abc", None),
        ("", None),
        (None, None),
    ]
    df = spark.createDataFrame(rows, "raw string, expected date").withColumn(
        "got", parse_date(F.col("raw"))
    )
    assert_column_equality(df, "got", "expected")


def test_parse_amount_decimal_comma(spark):
    rows = [
        ("1234.56", Decimal("1234.56")),
        ("1234,56", Decimal("1234.56")),  # recovered French decimal comma
        (" 80,25 ", Decimal("80.25")),
        ("-5", Decimal("-5.00")),  # parsed; the "<= 0" rule is a separate check
        ("abc", None),
        ("", None),
        (None, None),
    ]
    df = spark.createDataFrame(rows, "raw string, expected decimal(14,2)").withColumn(
        "got", parse_amount(F.col("raw"))
    )
    assert_column_equality(df, "got", "expected")


def test_ansi_mode_is_why_we_use_try_functions(spark):
    """Spark 4 = ANSI mode: a plain cast of a bad value stops the job. try_cast does not."""
    df = spark.createDataFrame([("abc",)], "raw string")
    with pytest.raises(Exception, match=r"(?i)cast"):
        df.select(F.col("raw").cast("int")).collect()
    assert df.select(F.col("raw").try_cast("int").alias("v")).first()["v"] is None
