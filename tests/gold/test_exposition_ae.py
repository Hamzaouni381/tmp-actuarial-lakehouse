"""Gold exposure and A/E (04_exposition_ae.sas): yearly segments, then the aggregates."""

from datetime import date
from decimal import Decimal

import pytest
from chispa import assert_approx_df_equality

from tmp_lakehouse.common.schemas import MORTALITY_SCHEMA
from tmp_lakehouse.gold import schemas as gold_schemas
from tmp_lakehouse.gold.base import policies_with_insured_and_death
from tmp_lakehouse.gold.exposition_ae import ae_synthese, exposition_ae, exposition_segments
from tmp_lakehouse.silver import schemas

VAL = date(2025, 12, 31)
FIRST_YEAR, LAST_YEAR = 2010, 2025

# TEST DOUBLE, NOT reference data: a flat qx per sex keeps the expected values readable
QX = {"F": Decimal("0.01000"), "M": Decimal("0.02000")}


def _pol(pid, iid, issue, end, lapse=None):
    return (pid, iid, "TMP10", issue, 10, end, Decimal("100000.00"), "A",
            Decimal("100.00"), "IN_FORCE", lapse)  # fmt: skip


INSURED = [
    ("IA", date(1980, 1, 1), "F", "N", "ARA"),
    ("IB", date(1990, 6, 15), "F", "N", "ARA"),
    ("IC", date(1970, 1, 1), "M", "N", "ARA"),
    ("ID", date(1960, 1, 1), "M", "N", "ARA"),
    ("IF", date(1975, 3, 10), "M", "Y", "ARA"),
]
POLICIES = [
    _pol("A", "IA", date(2023, 7, 1), date(2033, 6, 30)),  # mid-year start, observed to VAL
    _pol("B", "IB", date(2024, 3, 1), date(2034, 2, 28)),  # dies 2024-05-10: stops there
    _pol("C", "IC", date(2015, 1, 1), date(2024, 12, 31), lapse=date(2016, 6, 30)),  # lapses
    _pol("D", "ID", date(2005, 1, 1), date(2014, 12, 31)),  # starts before 2010: cut at 2010
    _pol("E", "IA", date(2026, 2, 1), date(2036, 1, 31)),  # starts after VAL: NO segment
    _pol("F", "IF", date(2020, 1, 1), date(2029, 12, 31)),  # dies ON 31/12/2021: counted 2021
]
CLAIMS = [
    ("CB", "B", date(2024, 5, 10), date(2024, 6, 1), Decimal("100000.00"), None, "PAID"),
    ("CF", "F", date(2021, 12, 31), date(2022, 1, 20), Decimal("100000.00"), None, "PAID"),
]

# policy, sex, year, start, end, age at start, days observed, death in segment
SEGMENTS = [
    ("A", "F", 2023, date(2023, 7, 1), date(2023, 12, 31), 43, 184, 0),
    ("A", "F", 2024, date(2024, 1, 1), date(2024, 12, 31), 44, 366, 0),  # leap year
    ("A", "F", 2025, date(2025, 1, 1), date(2025, 12, 31), 45, 365, 0),
    ("B", "F", 2024, date(2024, 3, 1), date(2024, 5, 10), 33, 71, 1),  # 33: birthday in June
    ("C", "M", 2015, date(2015, 1, 1), date(2015, 12, 31), 45, 365, 0),
    ("C", "M", 2016, date(2016, 1, 1), date(2016, 6, 30), 46, 182, 0),
    ("D", "M", 2010, date(2010, 1, 1), date(2010, 12, 31), 50, 365, 0),
    ("D", "M", 2011, date(2011, 1, 1), date(2011, 12, 31), 51, 365, 0),
    ("D", "M", 2012, date(2012, 1, 1), date(2012, 12, 31), 52, 366, 0),
    ("D", "M", 2013, date(2013, 1, 1), date(2013, 12, 31), 53, 365, 0),
    ("D", "M", 2014, date(2014, 1, 1), date(2014, 12, 31), 54, 365, 0),
    ("F", "M", 2020, date(2020, 1, 1), date(2020, 12, 31), 44, 366, 0),
    ("F", "M", 2021, date(2021, 1, 1), date(2021, 12, 31), 45, 365, 1),  # death on the last day
]


@pytest.fixture(scope="module")
def segments(spark):
    mortality = spark.createDataFrame(
        [("TEST DOUBLE", "n/a", sex, age, qx) for sex, qx in QX.items() for age in range(105)],
        MORTALITY_SCHEMA,
    )
    base = policies_with_insured_and_death(
        spark.createDataFrame(POLICIES, schemas.POLICIES),
        spark.createDataFrame(INSURED, schemas.INSURED),
        spark.createDataFrame(CLAIMS, schemas.CLAIMS),
    )
    return exposition_segments(base, mortality, VAL, FIRST_YEAR, LAST_YEAR)


def test_segments(spark, segments):
    expected = spark.createDataFrame(
        [
            (
                pid,
                sex,
                year,
                start,
                end,
                age,
                days / 365.25,
                death,
                QX[sex],
                days / 365.25 * float(QX[sex]),
            )
            for pid, sex, year, start, end, age, days, death in SEGMENTS
        ],  # fmt: skip
        gold_schemas.EXPOSITION_SEGMENTS,
    )
    assert_approx_df_equality(
        segments, expected, precision=1e-12, ignore_row_order=True, ignore_nullable=True
    )


# Hand-made segments to test the aggregates alone
D0 = date(2020, 1, 1)
AGG_INPUT = [
    ("X1", "F", 2020, D0, D0, 44, 1.0, 1, Decimal("0.01000"), 0.010),
    ("X2", "F", 2020, D0, D0, 47, 0.5, 0, Decimal("0.01000"), 0.005),  # same band as X1
    ("X3", "M", 2020, D0, D0, 30, 1.0, 0, Decimal("0.00000"), 0.0),  # nothing expected
    ("X4", "F", 2021, D0, D0, 45, 1.0, 0, Decimal("0.02000"), 0.020),
]


@pytest.fixture(scope="module")
def agg_input(spark):
    return spark.createDataFrame(AGG_INPUT, gold_schemas.EXPOSITION_SEGMENTS)


def test_exposition_ae(spark, agg_input):
    expected = spark.createDataFrame(
        [
            (2020, "F", "40-49", 2, 1.5, 1, 0.015, 1 / 0.015),
            (2020, "M", "30-39", 1, 1.0, 0, 0.0, None),  # 0 expected: ratio NULL, no error
            (2021, "F", "40-49", 1, 1.0, 0, 0.02, 0.0),
        ],
        gold_schemas.EXPOSITION_AE,
    )
    assert_approx_df_equality(
        exposition_ae(agg_input), expected, precision=1e-12, ignore_row_order=True,
        ignore_nullable=True,
    )  # fmt: skip


def test_ae_synthese_has_years_then_total(spark, agg_input):
    got = ae_synthese(agg_input)
    expected = spark.createDataFrame(
        [
            ("2020", 2.5, 1, 0.015, 1 / 0.015),
            ("2021", 1.0, 0, 0.02, 0.0),
            ("TOTAL", 3.5, 1, 0.035, 1 / 0.035),  # over ALL segments, not a sum of ratios
        ],
        gold_schemas.AE_SYNTHESE,
    )
    assert_approx_df_equality(
        got, expected, precision=1e-12, ignore_row_order=True, ignore_nullable=True
    )
    # SAS order by periode: '2020' < '2021' < 'TOTAL' (digits sort before letters)
    assert [r["periode"] for r in got.orderBy("periode").collect()] == ["2020", "2021", "TOTAL"]
