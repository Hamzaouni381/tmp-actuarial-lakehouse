"""Gold S/P (03_primes_sinistres.sas): Spark SQL table + pivot."""

from datetime import date
from decimal import Decimal

import pytest
from chispa import assert_approx_df_equality

from tmp_lakehouse.gold import schemas as gold_schemas
from tmp_lakehouse.gold.primes_sinistres import primes_sinistres_annee, sp_rapport
from tmp_lakehouse.silver import schemas


def _pol(pid, product):
    return (pid, "I1", product, date(2019, 1, 1), 10, date(2028, 12, 31),
            Decimal("100000.00"), "M", Decimal("100.00"), "IN_FORCE", None)  # fmt: skip


def _pre(prid, pid, due, amount, status):
    return (prid, pid, due, Decimal(amount), None, status)


def _clm(cid, pid, death, amount):
    # notified the NEXT year: the claim must count in the year of DEATH
    notified = date(death.year + 1, 1, 15)
    return (cid, pid, death, notified, Decimal(amount), None, "PAID")


POLICIES = [_pol("P1", "TMP05"), _pol("P2", "TMP10"), _pol("P3", "TMP05")]
PREMIUMS = [
    _pre("P1-000", "P1", date(2020, 1, 15), "100.00", "PAID"),  # TMP05 2020
    _pre("P1-001", "P1", date(2020, 6, 15), "100.00", "UNPAID"),  # written, not collected
    _pre("P3-000", "P3", date(2021, 3, 1), "50.00", "PAID"),  # TMP05 2021
    _pre("P2-000", "P2", date(2020, 2, 1), "300.00", "PAID"),  # TMP10 2020
    _pre("P2-001", "P2", date(2022, 2, 1), "0.00", "PAID"),  # TMP10 2022: premiums = 0
    _pre("P9-000", "P9", date(2020, 1, 1), "999.00", "PAID"),  # unknown policy: inner join drops it
]
CLAIMS = [
    _clm("C1", "P1", date(2021, 12, 20), "1000.00"),  # TMP05 2021
    _clm("C3", "P3", date(2023, 7, 1), "500.00"),  # TMP05 2023: claims, NO premiums (full join)
    _clm("C2", "P2", date(2022, 3, 1), "2000.00"),  # TMP10 2022: premiums = 0 -> sp NULL
]

D = Decimal
SP_CUM_TMP10 = 2000 / 300  # 6.666...
EXPECTED = [
    # product, year, written, collected, nb, claims, cum. written, cum. claims, sp, sp_cumule
    ("TMP05", 2020, D("200.00"), D("100.00"), 0, D("0.00"), D("200.00"), D("0.00"), 0.0, 0.0),
    ("TMP05", 2021, D("50.00"), D("50.00"), 1, D("1000.00"), D("250.00"), D("1000.00"), 20.0, 4.0),
    ("TMP05", 2023, D("0.00"), D("0.00"), 1, D("500.00"), D("250.00"), D("1500.00"), None, 6.0),
    # cumulated totals restart for each product: 300, not 250 + 300
    ("TMP10", 2020, D("300.00"), D("300.00"), 0, D("0.00"), D("300.00"), D("0.00"), 0.0, 0.0),
    ("TMP10", 2022, D("0.00"), D("0.00"), 1, D("2000.00"), D("300.00"), D("2000.00"),
     None, SP_CUM_TMP10),
]  # fmt: skip


@pytest.fixture(scope="module")
def ps(spark):
    return primes_sinistres_annee(
        spark,
        spark.createDataFrame(PREMIUMS, schemas.PREMIUMS),
        spark.createDataFrame(POLICIES, schemas.POLICIES),
        spark.createDataFrame(CLAIMS, schemas.CLAIMS),
    )


def test_primes_sinistres_annee(spark, ps):
    expected = spark.createDataFrame(EXPECTED, gold_schemas.PRIMES_SINISTRES_ANNEE)
    assert_approx_df_equality(
        ps, expected, precision=1e-9, ignore_row_order=True, ignore_nullable=True
    )


def test_sp_rapport_pivot(spark, ps):
    years = [2020, 2021, 2022, 2023]  # every year present in the data, nothing configured
    expected = spark.createDataFrame(
        [
            # 2022: no row for TMP05 -> NULL ; 2023: premiums = 0 -> sp NULL
            ("TMP05", 0.0, 20.0, None, None),
            ("TMP10", 0.0, None, None, None),
        ],
        gold_schemas.sp_rapport_schema(years),
    )
    got = sp_rapport(ps)
    assert got.columns == ["product_code", "sp_2020", "sp_2021", "sp_2022", "sp_2023"]
    assert_approx_df_equality(
        got, expected, precision=1e-9, ignore_row_order=True, ignore_nullable=True
    )


def test_sp_rapport_keeps_years_outside_the_exposure_range(spark):
    """SAS PROC TRANSPOSE makes a column for every year in the data, e.g. 2009."""
    ps = spark.createDataFrame(
        [
            ("TMP05", 2009, D("10.00"), D("10.00"), 0, D("0.00"), D("10.00"), D("0.00"), 0.0, 0.0),
            ("TMP05", 2026, D("10.00"), D("10.00"), 1, D("5.00"), D("20.00"), D("5.00"), 0.5, 0.25),
        ],  # fmt: skip
        gold_schemas.PRIMES_SINISTRES_ANNEE,
    )
    assert sp_rapport(ps).columns == ["product_code", "sp_2009", "sp_2026"]
