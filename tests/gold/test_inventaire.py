"""Gold inventaire (02_inventaire.sas): the "in force" rule at its boundaries, then the summary."""

from datetime import date
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from tmp_lakehouse.gold import schemas as gold_schemas
from tmp_lakehouse.gold.base import policies_with_insured_and_death
from tmp_lakehouse.gold.inventaire import inventaire_detail, inventaire_synthese
from tmp_lakehouse.silver import schemas

VAL = date(2025, 12, 31)


def _pol(
    pid,
    iid="I1",
    issue=date(2020, 1, 1),
    end=date(2029, 12, 31),
    lapse=None,
    status="IN_FORCE",
    product="TMP10",
    sa=Decimal("100000.00"),
    ap=Decimal("120.00"),
):
    return (pid, iid, product, issue, 10, end, sa, "M", ap, status, lapse)


POLICIES = [
    _pol("A"),  # plainly in force
    _pol("B", end=VAL),  # ends ON the valuation date: still in force (<=)
    _pol("C", end=date(2025, 12, 30)),  # expired the day before: out
    _pol("D", issue=date(2026, 1, 1)),  # not started yet: out
    _pol("E", lapse=VAL),  # lapsed ON the valuation date: out
    _pol("F", lapse=date(2026, 1, 15)),  # lapse after the valuation date: in force
    _pol("G"),  # death ON the valuation date (claim below): out
    _pol("H"),  # death after the valuation date: in force
    _pol("I", status="LAPSED"),  # status says lapsed, dates say in force: IN (status ignored)
    _pol("J", iid="I9"),  # insured unknown: dropped by the inner join
    _pol("K", iid="I2", product="TMP05", sa=Decimal("50000.00"), ap=Decimal("80.50")),
]
INSURED = [
    ("I1", date(1980, 12, 31), "F", "N", "ARA"),  # birthday ON the valuation date: 45
    ("I2", date(1986, 1, 1), "M", "Y", "IDF"),  # birthday tomorrow: still 39
]
CLAIMS = [
    ("CG", "G", VAL, VAL, Decimal("100000.00"), None, "PENDING"),
    ("CH", "H", date(2026, 1, 5), date(2026, 1, 6), Decimal("100000.00"), None, "PENDING"),
]


@pytest.fixture(scope="module")
def detail(spark):
    base = policies_with_insured_and_death(
        spark.createDataFrame(POLICIES, schemas.POLICIES),
        spark.createDataFrame(INSURED, schemas.INSURED),
        spark.createDataFrame(CLAIMS, schemas.CLAIMS),
    )
    return inventaire_detail(base, VAL)


def test_in_force_rule_boundaries(detail):
    assert sorted(r["policy_id"] for r in detail.collect()) == ["A", "B", "F", "H", "I", "K"]


def test_detail_row(spark, detail):
    expected = spark.createDataFrame(
        [
            (
                "K",
                "I2",
                "TMP05",
                date(2020, 1, 1),
                date(2029, 12, 31),
                "M",
                "Y",
                date(1986, 1, 1),
                39,
                "30-39",
                Decimal("50000.00"),
                Decimal("80.50"),
            )
        ],  # fmt: skip
        gold_schemas.INVENTAIRE_DETAIL,
    )
    assert_df_equality(detail.filter("policy_id = 'K'"), expected, ignore_nullable=True)


def test_synthese(spark, detail):
    expected = spark.createDataFrame(
        [
            # 5 policies of I1 (age 45): A, B, F, H, I
            ("TMP10", "F", "40-49", 5, Decimal("500000.00"), Decimal("600.00"), 45.0),
            ("TMP05", "M", "30-39", 1, Decimal("50000.00"), Decimal("80.50"), 39.0),
        ],
        gold_schemas.INVENTAIRE_SYNTHESE,
    )
    assert_df_equality(
        inventaire_synthese(detail), expected, ignore_row_order=True, ignore_nullable=True
    )
