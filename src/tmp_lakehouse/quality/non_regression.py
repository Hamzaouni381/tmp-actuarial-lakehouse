"""Non-regression: every SAS reference output vs its Spark table, row by row, column by column.

Same technique as datacompy, written in native Spark (no extra dependency, runs as is on
Databricks):
  1. read the SAS CSV as TEXT, then cast each column to the type of the Spark column
     (SAS dates are numbers of days since 1960-01-01: converted; '.' or '' = missing)
  2. FULL OUTER JOIN on the business key: a row present on one side only is a gap
  3. compare every other column: numbers with a tolerance, text and dates exactly
  4. summary per table + the detail of every differing row (which columns differ)

Tolerance: SAS computes in binary doubles and exports 15 significant digits
(63076.7200000001), Spark sums exact decimals (63076.72). A difference is real only if
|sas - spark| > ABS_TOL + REL_TOL x |sas|.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from functools import reduce
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, NumericType, StringType

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import overwrite_table, read_table

ABS_TOL = 1e-6
REL_TOL = 1e-9
SAS_EPOCH = "1960-01-01"


@dataclass(frozen=True)
class Check:
    name: str  # SAS file sas_legacy/outputs/<name>.csv = Spark table <layer>/<name>
    layer: str
    keys: tuple[str, ...]  # business key of one row
    count_duplicates: bool = False  # True when the key is not unique (rejets): compare counts


CHECKS = (
    Check("controle_volumes", "silver", ("table",)),
    # A raw line rejected twice for the same reason (2 copies of an invalid row) is a
    # legitimate duplicate key: compare HOW MANY times each (table, row_id, reason) occurs
    Check("rejets", "silver", ("table", "row_id", "reason"), count_duplicates=True),
    Check("inventaire_detail", "gold", ("policy_id",)),
    Check("inventaire_synthese", "gold", ("product_code", "sex", "tranche_age")),
    Check("primes_sinistres_annee", "gold", ("product_code", "annee")),
    Check("sp_rapport", "gold", ("product_code",)),
    Check("exposition_ae", "gold", ("annee", "sex", "tranche_age")),
    Check("ae_synthese", "gold", ("periode",)),
)


def read_sas_csv(spark: SparkSession, path: Path) -> DataFrame:
    """Every column as text (no inferSchema: types come from the Spark side)."""
    return spark.read.option("header", True).csv(str(path.resolve()))


def _sas_missing(c: Column) -> Column:
    """SAS writes a missing number as '.' (or nothing): both become null."""
    t = F.trim(c)
    return F.when(t.isin("", "."), F.lit(None)).otherwise(t)


def _sas_date(c: Column) -> Column:
    """SAS date = days since 1960-01-01 (20278 = 2015-07-09); also accepts 'YYYY-MM-DD'.

    Before 1960 the number is NEGATIVE (-521 = 1958-07-29): test the ISO shape, not a '-'.
    """
    v = _sas_missing(c)
    iso = v.rlike(r"^\d{4}-\d{2}-\d{2}$")
    return F.when(iso, F.try_to_date(v, "yyyy-MM-dd")).otherwise(
        F.date_add(F.lit(SAS_EPOCH).cast("date"), v.try_cast("int"))
    )


def align_sas(sas: DataFrame, spark_df: DataFrame) -> DataFrame:
    """Cast every SAS text column to the type of the Spark column of the same name."""
    types = {f.name: f.dataType for f in spark_df.schema.fields}
    missing = [c for c in sas.columns if c not in types]
    if missing:
        raise ValueError(f"SAS columns absent from the Spark table: {missing}")
    cols = []
    for name in sas.columns:
        t = types[name]
        if isinstance(t, DateType):
            cols.append(_sas_date(F.col(name)).alias(name))
        elif isinstance(t, NumericType):
            cols.append(_sas_missing(F.col(name)).try_cast("double").alias(name))
        else:
            cols.append(_sas_missing(F.col(name)).alias(name))
    return sas.select(cols)


def _comparable(df: DataFrame) -> DataFrame:
    """Numbers as double (decimal vs double would never be 'equal'), the rest unchanged."""
    return df.select(
        [
            F.col(f.name).cast("double").alias(f.name)
            if isinstance(f.dataType, NumericType)
            else F.col(f.name)
            for f in df.schema.fields
        ]
    )


def _differs(a: Column, b: Column, numeric: bool) -> Column:
    """True when the two values differ (null vs null = equal)."""
    same = a.eqNullSafe(b)
    if numeric:
        close = F.abs(a - b) <= F.lit(ABS_TOL) + F.lit(REL_TOL) * F.abs(a)
        same = same | F.coalesce(close, F.lit(False))
    return ~same


def compare(sas: DataFrame, spark_df: DataFrame, keys: Sequence[str]) -> DataFrame:
    """One row per key present on either side, with `status` and the differing columns.

    status: ok | only_sas | only_spark | diff
    """
    keys = list(keys)
    sas = _comparable(sas)
    spk = _comparable(spark_df.select(sas.columns))  # same columns, same order
    values = [c for c in sas.columns if c not in keys]
    numeric = {f.name for f in sas.schema.fields if f.dataType.typeName() == "double"}

    left = sas.select(*keys, *[F.col(c).alias(f"{c}__sas") for c in values]).withColumn(
        "_in_sas", F.lit(True)
    )
    right = spk.select(*keys, *[F.col(c).alias(f"{c}__spark") for c in values]).withColumn(
        "_in_spark", F.lit(True)
    )
    joined = left.join(right, keys, "full")

    diff_flags = [
        F.when(_differs(F.col(f"{c}__sas"), F.col(f"{c}__spark"), c in numeric), F.lit(c))
        for c in values
    ]
    diff_columns = F.array_compact(F.array(*diff_flags)) if diff_flags else F.array()
    return joined.withColumn("diff_columns", diff_columns).withColumn(
        "status",
        F.when(F.col("_in_spark").isNull(), "only_sas")
        .when(F.col("_in_sas").isNull(), "only_spark")
        .when(F.size("diff_columns") > 0, "diff")
        .otherwise("ok"),
    )


def _counted(df: DataFrame, keys: Sequence[str]) -> DataFrame:
    return df.groupBy(*keys).agg(F.count("*").cast("long").alias("nb"))


def run_check(spark: SparkSession, check: Check, cfg: PipelineConfig) -> DataFrame:
    """Compare one SAS output with its Spark table. Returns compare()'s result.

    Only the SAS columns are compared: the Spark table may carry extra ones
    (rejets has the raw line as JSON, for instance).
    """
    sas = read_sas_csv(spark, cfg.sas_outputs_dir / f"{check.name}.csv")
    spark_df = read_table(spark, cfg.lakehouse_dir, check.layer, check.name)
    if check.count_duplicates:
        sas = _counted(sas, check.keys)
        spark_df = _counted(spark_df, check.keys)
    else:
        spark_df = spark_df.select(sas.columns)
    return compare(align_sas(sas, spark_df), spark_df, check.keys)


def run_non_regression(spark: SparkSession, cfg: PipelineConfig) -> list[dict]:
    """Every check; writes quality.non_regression_details. Returns one summary per table."""
    summaries, parts = [], []
    for check in CHECKS:
        result = run_check(spark, check, cfg)
        summaries.append(summarize(check.name, result))
        parts.append(details(check.name, result, check.keys))
    overwrite_table(
        all_details(spark, parts), cfg.lakehouse_dir, "quality", "non_regression_details"
    )
    return summaries


def has_gaps(summaries: list[dict]) -> bool:
    return any(s["diff"] or s["only_sas"] or s["only_spark"] for s in summaries)


def report_non_regression(summaries: list[dict]) -> str:
    head = (
        f"  {'table':<24} {'SAS':>8} {'Spark':>8} {'ok':>8} {'diff':>6} "
        f"{'only SAS':>9} {'only Spark':>11}"
    )
    lines = ["Non-regression SAS vs Spark (row by row, column by column):", head]
    for s in summaries:
        lines.append(
            f"  {s['table']:<24} {s['rows_sas']:>8,} {s['rows_spark']:>8,} {s['ok']:>8,} "
            f"{s['diff']:>6,} {s['only_sas']:>9,} {s['only_spark']:>11,}"
        )
        if s["diff_by_column"]:
            lines.append(f"    differing columns: {s['diff_by_column']}")
    verdict = "GAPS FOUND: see quality/non_regression_details" if has_gaps(summaries) else "0 gap"
    lines.append(f"  => {verdict}")
    return "\n".join(lines)


def summarize(name: str, result: DataFrame) -> dict:
    counts = {
        r["status"]: r["n"] for r in result.groupBy("status").agg(F.count("*").alias("n")).collect()
    }
    by_column = (
        result.select(F.explode("diff_columns").alias("col")).groupBy("col").count().collect()
    )
    return {
        "table": name,
        "rows_sas": counts.get("ok", 0) + counts.get("diff", 0) + counts.get("only_sas", 0),
        "rows_spark": counts.get("ok", 0) + counts.get("diff", 0) + counts.get("only_spark", 0),
        "ok": counts.get("ok", 0),
        "diff": counts.get("diff", 0),
        "only_sas": counts.get("only_sas", 0),
        "only_spark": counts.get("only_spark", 0),
        "diff_by_column": {r["col"]: r["count"] for r in by_column},
    }


def details(name: str, result: DataFrame, keys: Sequence[str]) -> DataFrame:
    """Every non-ok row, in one common format: table, key (as text), status, columns."""
    key_text = F.concat_ws("|", *[F.col(k).cast(StringType()) for k in keys])
    return result.filter(F.col("status") != "ok").select(
        F.lit(name).alias("table"),
        key_text.alias("key"),
        "status",
        F.array_join("diff_columns", ",").alias("diff_columns"),
    )


def all_details(spark: SparkSession, parts: list[DataFrame]) -> DataFrame:
    if not parts:
        return spark.createDataFrame(
            [], "table string, key string, status string, diff_columns string"
        )
    return reduce(DataFrame.unionByName, parts)
