"""Inject data-quality defects (~2 % of rows) into the clean tables, and log each one.

Real extracts from legacy systems are dirty: duplicates, missing values, mixed date
formats, French decimal commas, orphan keys... The silver layer (phase 3) must detect
and quarantine them. The manifest lets us PROVE that it catches every injected defect.

Steps for one table:
  1. cast every column to string (a CSV is text: that is what makes defects possible)
  2. pick ~defect_rate of the rows and ONE defect type per row (hash-based, reproducible)
  3. apply the defect with when(defect == type, damaged value).otherwise(column)
  4. DUPLICATE rows are appended a second time with unionByName
"""

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType

from tmp_lakehouse.common.hashrand import uniform
from tmp_lakehouse.generate.config import GeneratorConfig


@dataclass(frozen=True)
class Defect:
    name: str
    column: str | None  # None: the defect touches the whole row (DUPLICATE)
    damage: Callable[[Column], Column] | None = None


def _dmy(c: Column) -> Column:  # "2024-03-15" -> "15/03/2024"
    return F.date_format(F.to_date(c, "yyyy-MM-dd"), "dd/MM/yyyy")


def _decimal_comma(c: Column) -> Column:  # "1234.56" -> "1234,56"
    return F.regexp_replace(c, r"\.", ",")


def _padded(c: Column) -> Column:  # "P00001231" -> "  P00001231 "
    return F.concat(F.lit("  "), c, F.lit(" "))


def _null(_: Column) -> Column:
    return F.lit(None).cast("string")


def _orphan(prefix: str) -> Callable[[Column], Column]:
    # "P00001231" -> "PX0001231": same shape, but no such key exists
    return lambda c: F.concat(F.lit(prefix), F.substring(c, 3, 50))


DUPLICATE = Defect("DUPLICATE", None)

CATALOG: dict[str, tuple[str, list[Defect]]] = {
    # table: (id column, applicable defects)
    "insured": (
        "insured_id",
        [
            DUPLICATE,
            Defect("WHITESPACE_ID", "insured_id", _padded),
            Defect("MISSING_BIRTH_DATE", "birth_date", _null),
            Defect("DATE_FORMAT_DMY", "birth_date", _dmy),
            Defect("MISSING_SEX", "sex", _null),
            Defect("INVALID_SEX", "sex", lambda c: F.lit("X")),
            Defect("LOWERCASE_SEX", "sex", F.lower),
        ],
    ),
    "policies": (
        "policy_id",
        [
            DUPLICATE,
            Defect("WHITESPACE_ID", "policy_id", _padded),
            Defect("DATE_FORMAT_DMY", "issue_date", _dmy),
            Defect("DECIMAL_COMMA", "annual_premium", _decimal_comma),
            Defect("NON_POSITIVE_SUM_ASSURED", "sum_assured", lambda c: F.concat(F.lit("-"), c)),
            Defect("ORPHAN_INSURED", "insured_id", _orphan("IX")),
        ],
    ),
    "premiums": (
        "premium_id",
        [
            DUPLICATE,
            Defect("DATE_FORMAT_DMY", "due_date", _dmy),
            Defect("DECIMAL_COMMA", "amount", _decimal_comma),
            Defect("MISSING_AMOUNT", "amount", _null),
            Defect("ORPHAN_POLICY", "policy_id", _orphan("PX")),
        ],
    ),
    "claims": (
        "claim_id",
        [
            DUPLICATE,
            Defect("DATE_FORMAT_DMY", "death_date", _dmy),
            Defect("DECIMAL_COMMA", "claim_amount", _decimal_comma),
            Defect("ORPHAN_POLICY", "policy_id", _orphan("PX")),
            # 30 years earlier: before any issue date (max term is 25 years)
            Defect(
                "DEATH_OUTSIDE_COVERAGE",
                "death_date",
                lambda c: F.date_format(
                    F.add_months(F.to_date(c, "yyyy-MM-dd"), -360), "yyyy-MM-dd"
                ),
            ),
        ],
    ),
}

MANIFEST_COLUMNS = ["table", "row_id", "defect_type"]


def to_raw_strings(df: DataFrame) -> DataFrame:
    """Cast every column to string with fixed formats, like a CSV extract."""
    cols = []
    for field in df.schema.fields:
        c = F.col(field.name)
        if isinstance(field.dataType, DateType):
            c = F.date_format(c, "yyyy-MM-dd")
        elif not isinstance(field.dataType, DecimalType):
            c = c.cast("string")
        cols.append(c.cast("string").alias(field.name))  # decimal(14,2) -> "1234.50"
    return df.select(cols)


def inject_defects(
    clean: DataFrame, table: str, cfg: GeneratorConfig
) -> tuple[DataFrame, DataFrame]:
    """Return (dirty table, manifest). `clean` must already be all-string columns."""
    id_col, defects = CATALOG[table]
    names = F.array(*[F.lit(d.name) for d in defects])
    hit = uniform(cfg.seed, f"defect-hit-{table}", id_col) < cfg.defect_rate
    pick = (F.floor(uniform(cfg.seed, f"defect-type-{table}", id_col) * len(defects)) + 1).cast(
        "int"
    )
    tagged = clean.withColumn("_defect", F.when(hit, F.element_at(names, pick)))

    # The manifest uses the ORIGINAL id (before WHITESPACE_ID damages it)
    manifest = tagged.filter(F.col("_defect").isNotNull()).select(
        F.lit(table).alias("table"),
        F.col(id_col).alias("row_id"),
        F.col("_defect").alias("defect_type"),
    )

    dirty = tagged
    for defect in defects:
        if defect.column is None or defect.damage is None:
            continue
        col = F.col(defect.column)
        dirty = dirty.withColumn(
            defect.column,
            F.when(F.col("_defect") == defect.name, defect.damage(col)).otherwise(col),
        )
    duplicates = dirty.filter(F.col("_defect") == DUPLICATE.name)
    dirty = dirty.unionByName(duplicates).drop("_defect")
    return dirty, manifest
