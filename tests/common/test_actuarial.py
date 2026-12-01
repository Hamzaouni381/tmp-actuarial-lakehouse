"""Age in completed years and age bands: exact SAS semantics (%age macro, agebd format)."""

from datetime import date

import pytest
from chispa import assert_column_equality
from pyspark.sql import functions as F

from tmp_lakehouse.common.actuarial import age_at, age_band


def test_age_at_follows_the_sas_birthday_rule(spark):
    rows = [
        # birth, at, expected
        (date(1980, 6, 15), date(2025, 6, 14), 44),  # day before the birthday
        (date(1980, 6, 15), date(2025, 6, 15), 45),  # the birthday itself counts
        (date(1980, 6, 15), date(2025, 5, 31), 44),  # earlier month
        (date(1980, 6, 15), date(2025, 12, 31), 45),  # later month
        (date(1980, 2, 29), date(2025, 2, 28), 44),  # born 29 Feb, non-leap year: not yet
        (date(1980, 2, 29), date(2025, 3, 1), 45),
        (date(1980, 2, 29), date(2024, 2, 29), 44),  # leap year: birthday reached
        (None, date(2025, 1, 1), None),  # missing birth date -> missing age
    ]
    df = spark.createDataFrame(rows, "birth date, at date, expected int").withColumn(
        "age", age_at(F.col("birth"), F.col("at"))
    )
    assert_column_equality(df, "age", "expected")


@pytest.mark.parametrize(
    ("age", "band"),
    [
        (17, "18-29"),  # SAS "low - 29": anything below 30, even under 18
        (18, "18-29"),
        (29, "18-29"),
        (30, "30-39"),
        (49, "40-49"),
        (50, "50-59"),
        (69, "60-69"),
        (70, "70+"),
        (95, "70+"),
        (None, None),  # missing stays missing, never "70+"
    ],
)
def test_age_band_bounds(spark, age, band):
    df = spark.createDataFrame([(age,)], "age int").select(age_band(F.col("age")).alias("band"))
    assert df.collect()[0]["band"] == band
