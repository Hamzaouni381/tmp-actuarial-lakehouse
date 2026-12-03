"""Silver quality rules: one small scenario that exercises every reject reason of 01_import_qualite.

Each raw line below is commented with what silver must do with it.
"""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql.types import LongType, StructField, StructType

from tmp_lakehouse.bronze.ingest import RAW_COLUMNS, string_schema
from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import overwrite_table
from tmp_lakehouse.silver import build, schemas
from tmp_lakehouse.silver.build import (
    VolumeControlError,
    assert_volumes_balance,
    build_silver,
    volume_control,
)
from tmp_lakehouse.silver.rules import dedup, parse_mortality

INSURED = [
    ("I1", "1980-01-01", "F", "N", "ARA"),  # ok
    ("  I2 ", "15/03/1985", "m", "N", "IDF"),  # ok once recovered: trim, date, upper
    ("I3", None, "F", "N", "ARA"),  # MISSING_BIRTH_DATE
    ("I4", "1980-13-45", "F", "N", "ARA"),  # INVALID_DATE
    ("I5", "1980-01-01", "  ", "N", "ARA"),  # MISSING_SEX (blank = missing)
    ("I6", "1980-01-01", "X", "N", "ARA"),  # INVALID_SEX
    ("I1", "1980-01-01", "F", "N", "ARA"),  # DUPLICATE of line 0
    ("I7", None, "X", "N", "ARA"),  # two problems: the FIRST rule wins -> MISSING_BIRTH_DATE
    ("I7", None, "X", "N", "ARA"),  # same line again: row rules run BEFORE dedup
]


def _pol(pid, iid, issue="2015-01-01", end="2024-12-31", sa="100000.00", ap="120.50", lapse=None):
    return (pid, iid, "TMP10", issue, "10", end, sa, "M", ap, "IN_FORCE", lapse)


POLICIES = [
    _pol("P1", "I1"),  # ok
    # ok once recovered (DD/MM/YYYY, comma); an unreadable lapse date is just missing
    _pol(" P2", "I2", issue="01/06/2020", end="2025-05-31", ap="80,25", lapse="not-a-date"),
    _pol("P3", "I6"),  # REJECTED_PARENT: I6 exists but was rejected
    _pol("P4", "I9"),  # ORPHAN_INSURED: I9 is in no raw file
    _pol("P5", "I1", sa="0"),  # NON_POSITIVE_SUM_ASSURED
    _pol("P6", "I1", ap=None),  # MISSING_AMOUNT
    _pol("P7", "I1", issue=None),  # INVALID_DATE
    _pol("P8", "I9", sa="-5"),  # orphan AND bad amount: row rules first -> NON_POSITIVE
]

PREMIUMS = [
    ("P1-000", "P1", "2015-01-01", "10.04", "2015-01-02", "PAID"),  # ok
    ("P1-001", "P1", "01/02/2015", "10,04", None, "UNPAID"),  # ok once recovered
    ("P1-002", "P1", "2015-03-01", None, None, "UNPAID"),  # MISSING_AMOUNT
    ("P3-000", "P3", "2015-01-01", "10.04", None, "UNPAID"),  # REJECTED_PARENT: I6 -> P3 -> here
    ("P9-000", "P9", "2015-01-01", "10.04", None, "UNPAID"),  # ORPHAN_POLICY
    ("P1-000", "P1", "2015-01-01", "10.04", "2015-01-02", "PAID"),  # DUPLICATE
]

CLAIMS = [
    ("C1", "P1", "2024-12-31", "2025-01-10", "100000,00", None, "PENDING"),  # ok: on end_date
    ("C2", " P2", "2019-01-01", "2019-02-01", "50000.00", None, "PAID"),  # before issue: OUTSIDE
    ("C3", "P4", "2020-01-01", "2020-02-01", "100000.00", None, "PENDING"),  # REJECTED_PARENT
    ("C1", "P1", "2024-12-31", "2025-01-10", "100000,00", None, "PENDING"),  # DUPLICATE
]

MORTALITY = [
    ("INSEE DEC6", "2023-2025", "F", "40", "0.00100"),
    ("INSEE DEC6", "2023-2025", "M", "40", "0.00150"),
]

EXPECTED_REJECTS = sorted(
    [
        ("insured", "I3", "MISSING_BIRTH_DATE"),
        ("insured", "I4", "INVALID_DATE"),
        ("insured", "I5", "MISSING_SEX"),
        ("insured", "I6", "INVALID_SEX"),
        ("insured", "I1", "DUPLICATE"),
        ("insured", "I7", "MISSING_BIRTH_DATE"),
        ("insured", "I7", "MISSING_BIRTH_DATE"),
        ("policies", "P3", "REJECTED_PARENT"),
        ("policies", "P4", "ORPHAN_INSURED"),
        ("policies", "P5", "NON_POSITIVE_SUM_ASSURED"),
        ("policies", "P6", "MISSING_AMOUNT"),
        ("policies", "P7", "INVALID_DATE"),
        ("policies", "P8", "NON_POSITIVE_SUM_ASSURED"),
        ("premiums", "P1-002", "MISSING_AMOUNT"),
        ("premiums", "P3-000", "REJECTED_PARENT"),
        ("premiums", "P9-000", "ORPHAN_POLICY"),
        ("premiums", "P1-000", "DUPLICATE"),
        ("claims", "C2", "DEATH_OUTSIDE_COVERAGE"),
        ("claims", "C3", "REJECTED_PARENT"),
        ("claims", "C1", "DUPLICATE"),
    ]
)


def _bronze(spark, table, rows):
    """A bronze-like DataFrame: raw text columns + _line_seq = position in the 'file'."""
    schema = StructType(
        string_schema(RAW_COLUMNS[table]).fields + [StructField("_line_seq", LongType())]
    )
    return spark.createDataFrame([(*row, i) for i, row in enumerate(rows)], schema)


@pytest.fixture(scope="module")
def bronze(spark):
    return {
        "insured": _bronze(spark, "insured", INSURED),
        "policies": _bronze(spark, "policies", POLICIES),
        "premiums": _bronze(spark, "premiums", PREMIUMS),
        "claims": _bronze(spark, "claims", CLAIMS),
        "mortality_table": _bronze(spark, "mortality_table", MORTALITY),
    }


@pytest.fixture(scope="module")
def silver(bronze):
    return build_silver(bronze)


def _ids(df, key):
    return sorted(r[key] for r in df.collect())


def test_every_reject_has_the_sas_reason(silver):
    got = sorted(tuple(r) for r in silver.rejets.select("table", "row_id", "reason").collect())
    assert got == EXPECTED_REJECTS


def test_kept_rows(silver):
    assert _ids(silver.insured, "insured_id") == ["I1", "I2"]
    assert _ids(silver.policies, "policy_id") == ["P1", "P2"]
    assert _ids(silver.premiums, "premium_id") == ["P1-000", "P1-001"]
    assert _ids(silver.claims, "claim_id") == ["C1"]


def test_recovered_values_are_corrected(silver):
    i2 = silver.insured.filter("insured_id = 'I2'").first()
    assert (i2["birth_date"], i2["sex"]) == (date(1985, 3, 15), "M")

    p2 = silver.policies.filter("policy_id = 'P2'").first()
    assert p2["issue_date"] == date(2020, 6, 1)
    assert p2["annual_premium"] == Decimal("80.25")
    assert p2["lapse_date"] is None

    p1_001 = silver.premiums.filter("premium_id = 'P1-001'").first()
    assert (p1_001["due_date"], p1_001["amount"]) == (date(2015, 2, 1), Decimal("10.04"))
    assert silver.claims.first()["claim_amount"] == Decimal("100000.00")


def test_a_reject_can_be_traced_to_its_raw_line(silver):
    i4 = silver.rejets.filter("row_id = 'I4'").first()
    assert i4["_line_seq"] == 3  # 4th line of the file
    assert '"birth_date":"1980-13-45"' in i4["raw_record"]  # exactly what was received


def test_silver_schemas_are_the_contract(silver):
    def types(schema):
        return [(f.name, f.dataType) for f in schema.fields]

    assert types(silver.insured.schema) == types(schemas.INSURED)
    assert types(silver.policies.schema) == types(schemas.POLICIES)
    assert types(silver.premiums.schema) == types(schemas.PREMIUMS)
    assert types(silver.claims.schema) == types(schemas.CLAIMS)
    assert types(silver.mortality.schema) == types(schemas.MORTALITY)
    assert types(silver.rejets.schema) == types(schemas.REJETS)


def test_volumes_balance(bronze, silver):
    volumes = volume_control(bronze, silver.entities(), silver.rejets)
    got = sorted(tuple(r) for r in volumes.collect())
    assert got == [
        # table, nb_lus, nb_rejetes, nb_retenus, ecart
        ("claims", 4, 3, 1, 0),
        ("insured", 9, 7, 2, 0),
        ("policies", 8, 6, 2, 0),
        ("premiums", 6, 4, 2, 0),
    ]
    assert_volumes_balance(volumes)  # does not raise


def test_unbalanced_volumes_stop_the_job(spark):
    volumes = spark.createDataFrame([("insured", 10, 1, 8, 1)], schemas.CONTROLE_VOLUMES)
    with pytest.raises(VolumeControlError, match="insured: ecart=1"):
        assert_volumes_balance(volumes)


def test_a_failed_volume_control_writes_nothing(spark, bronze, tmp_path, monkeypatch):
    """The check runs BEFORE the writes: silver is never left with unchecked data."""
    for name, df in bronze.items():
        overwrite_table(df, PipelineConfig(lakehouse_dir=tmp_path), "bronze", name)
    unbalanced = spark.createDataFrame([("insured", 10, 1, 8, 1)], schemas.CONTROLE_VOLUMES)
    monkeypatch.setattr(build, "volume_control", lambda *args: unbalanced)

    with pytest.raises(VolumeControlError):
        build.run_silver(spark, PipelineConfig(lakehouse_dir=tmp_path))
    assert not (tmp_path / "silver").exists()


def test_dedup_keeps_the_first_line_of_the_file(spark):
    df = spark.createDataFrame(
        [("K1", "late", 5, "{}"), ("K1", "early", 2, "{}"), ("K2", "only", 3, "{}")],
        "row_id string, value string, _line_seq long, raw_record string",
    )
    kept, rejected = dedup(df, "row_id", "t")
    assert sorted((r["row_id"], r["value"]) for r in kept.collect()) == [
        ("K1", "early"),
        ("K2", "only"),
    ]
    assert [(r["row_id"], r["reason"], r["_line_seq"]) for r in rejected.collect()] == [
        ("K1", "DUPLICATE", 5)
    ]


def test_a_broken_life_table_stops_the_job(spark):
    bad = _bronze(spark, "mortality_table", [("INSEE DEC6", "2023-2025", "F", "40", "abc")])
    with pytest.raises(Exception, match=r"(?i)cast"):
        parse_mortality(bad).collect()
