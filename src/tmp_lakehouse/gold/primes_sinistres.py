"""Gold premiums / claims / loss ratio (S/P). Migrated from 03_primes_sinistres.sas.

primes_sinistres_annee : written in Spark SQL (sql/primes_sinistres_annee.sql), to show
                         the same logic as the SAS PROC SQL + RETAIN, in standard SQL.
sp_rapport             : DataFrame API pivot (SAS PROC TRANSPOSE), one column per year.

Known difference with SAS, kept on purpose: SAS sums amounts as binary doubles
(63076.7200000001), Spark sums exact decimals (63076.72). The ratios then differ in the
15th digit: the phase 4 comparison uses a tolerance for them.
"""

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


def sp_rapport(primes_sinistres: DataFrame) -> DataFrame:
    """One row per product, one column sp_<year> per year (SAS PROC TRANSPOSE ... prefix=sp_).

    Like PROC TRANSPOSE, one column for EVERY year present in the data, not for a configured
    range (a premium due in 2009 still gets its sp_2009 column, as in the SAS output).
    The years are read first (one small distinct query) and then given to pivot(): the
    column order is stable, sorted by year. first() is safe: one row per (product, year).
    """
    years = _years(primes_sinistres)
    if not years:  # empty portfolio: nothing to pivot, keep only the product column
        return conform(primes_sinistres.select("product_code"), schemas.sp_rapport_schema([]))
    wide = primes_sinistres.groupBy("product_code").pivot("annee", years).agg(F.first("sp"))
    renamed = wide.select("product_code", *[F.col(str(y)).alias(f"sp_{y}") for y in years])
    return conform(renamed, schemas.sp_rapport_schema(years))


def _years(primes_sinistres: DataFrame) -> list[int]:
    rows = primes_sinistres.select("annee").distinct().orderBy("annee").collect()
    return [r["annee"] for r in rows]
