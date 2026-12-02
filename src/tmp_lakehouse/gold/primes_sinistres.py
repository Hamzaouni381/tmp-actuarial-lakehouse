"""Gold premiums / claims / loss ratio (S/P). Migrated from 03_primes_sinistres.sas.

primes_sinistres_annee : written in Spark SQL (sql/primes_sinistres_annee.sql), to show
                         the same logic as the SAS PROC SQL + RETAIN, in standard SQL.
sp_rapport             : DataFrame API pivot (SAS PROC TRANSPOSE), one column per year.

Known difference with SAS, kept on purpose: SAS sums amounts as binary doubles
(63076.7200000001), Spark sums exact decimals (63076.72). The ratios then differ in the
15th digit: the phase 4 comparison uses a tolerance for them.
"""

from collections.abc import Sequence
from importlib.resources import files

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from tmp_lakehouse.common.schemas import conform
from tmp_lakehouse.gold import schemas

_SQL = files("tmp_lakehouse.gold").joinpath("sql", "primes_sinistres_annee.sql")


def primes_sinistres_annee(
    spark: SparkSession, premiums: DataFrame, policies: DataFrame, claims: DataFrame
) -> DataFrame:
    """Product x year: premiums written / collected, claims, yearly and cumulative S/P."""
    query = _SQL.read_text(encoding="utf-8")
    # DataFrames as named parameters: no global temp view, nothing leaks between jobs
    df = spark.sql(query, premiums=premiums, policies=policies, claims=claims)
    return conform(df, schemas.PRIMES_SINISTRES_ANNEE)


def sp_rapport(primes_sinistres: DataFrame, years: Sequence[int]) -> DataFrame:
    """One row per product, one column sp_<year> per year (SAS PROC TRANSPOSE ... prefix=sp_).

    The year values are given to pivot(): Spark does not need an extra pass over the data
    to discover them, and the columns are always the same, even for an empty year.
    first() is safe: there is exactly one row per (product, year).
    """
    wide = primes_sinistres.groupBy("product_code").pivot("annee", list(years)).agg(F.first("sp"))
    renamed = wide.select("product_code", *[F.col(str(y)).alias(f"sp_{y}") for y in years])
    return conform(renamed, schemas.sp_rapport_schema(years))
