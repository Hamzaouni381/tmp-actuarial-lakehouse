"""Gold exposure and Actual / Expected mortality (A/E). Migrated from 04_exposition_ae.sas.

    exit date        = earliest of lapse date and (valid) death date
    observation end  = earliest of end_date, valuation date, exit date
    For each calendar year Y in [first_year, last_year], one SEGMENT:
      start    = max(issue_date, 01/01/Y)       end = min(observation end, 31/12/Y)
      exposure = (end - start + 1) / 365.25      age = completed years at the START
      death    = 1 if the death date falls inside the segment
    expected deaths = exposure x qx(sex, age)      A/E = actual / expected

Simplified conventions reproduced ON PURPOSE (an actuary would discuss them): central
exposure multiplied by an initial rate qx, age frozen over the segment, general-population
table (INSEE) without selection. The migration must give the SAS numbers, not better ones.

Added vs SAS: the segments are persisted (gold.exposition_segments) instead of living in
WORK, so that every A/E figure can be traced back to its policies.
"""

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from tmp_lakehouse.common.actuarial import age_at, age_band
from tmp_lakehouse.common.schemas import conform
from tmp_lakehouse.gold import schemas

DAYS_PER_YEAR = 365.25


def exposition_segments(
    base: DataFrame,
    mortality: DataFrame,
    valuation_date: date,
    first_year: int,
    last_year: int,
) -> DataFrame:
    """One row per policy x calendar year of observation, with its expected deaths.

    `base` = gold.base.policies_with_insured_and_death(); `mortality` = silver.mortality.
    """
    exit_date = F.least("lapse_date", "death_date")  # least() skips nulls, like SAS min()
    obs_end = F.least(F.col("end_date"), F.lit(valuation_date), exit_date)
    first = F.greatest(F.year("issue_date"), F.lit(first_year))
    last = F.least(F.year(obs_end), F.lit(last_year))

    spans = base.select(
        "policy_id", "sex", "birth_date", "issue_date", "death_date",
        obs_end.alias("obs_end"), first.alias("_y0"), last.alias("_y1"),
    ).filter(
        # SAS `do annee = a to b` runs 0 times when a > b, but sequence(a, b) would
        # count DOWN ([2026, 2025]): drop those policies before exploding
        F.col("_y0") <= F.col("_y1")
    )  # fmt: skip

    # SAS DO loop + OUTPUT: one policy becomes one row per year
    years = spans.withColumn("annee", F.explode(F.sequence("_y0", "_y1")))

    start = F.greatest(F.col("issue_date"), F.make_date("annee", F.lit(1), F.lit(1)))
    end = F.least(F.col("obs_end"), F.make_date("annee", F.lit(12), F.lit(31)))
    segments = (
        years.withColumn("debut", start)
        .withColumn("fin", end)
        .filter(F.col("fin") >= F.col("debut"))
        .withColumn("exposition", (F.datediff("fin", "debut") + 1) / F.lit(DAYS_PER_YEAR))
        .withColumn("age", age_at(F.col("birth_date"), F.col("debut")))
        .withColumn("deces", _death_in_segment().cast("int"))
    )

    # 210-row reference table: broadcast it, the segments are never shuffled
    with_qx = segments.join(
        F.broadcast(mortality.select("sex", "age", "qx")), ["sex", "age"], "left"
    ).withColumn("deces_attendus", F.col("exposition") * F.col("qx").cast("double"))
    return conform(with_qx, schemas.EXPOSITION_SEGMENTS)


def _death_in_segment() -> Column:
    # null death_date: isNotNull() is false, and false AND null = false (never null)
    return F.col("death_date").isNotNull() & F.col("death_date").between(
        F.col("debut"), F.col("fin")
    )


def _ae_measures() -> list[Column]:
    return [
        F.sum("exposition").alias("exposition"),
        F.sum("deces").alias("deces_reels"),
        F.sum("deces_attendus").alias("deces_attendus"),
    ]


def _with_ratio(df: DataFrame) -> DataFrame:
    # try_divide: no expected death -> NULL (SAS: missing), instead of an ANSI error
    return df.withColumn("ratio_ae", F.try_divide("deces_reels", "deces_attendus"))


def exposition_ae(segments: DataFrame) -> DataFrame:
    """Calendar year x sex x age band: segments, exposure, actual / expected deaths, A/E."""
    grouped = segments.groupBy("annee", "sex", age_band(F.col("age")).alias("tranche_age")).agg(
        F.count("*").alias("nb_segments"), *_ae_measures()
    )
    return conform(_with_ratio(grouped), schemas.EXPOSITION_AE)


def ae_synthese(segments: DataFrame) -> DataFrame:
    """A/E by calendar year, plus one TOTAL row over all years (SAS OUTER UNION CORR)."""
    by_year = segments.groupBy(F.col("annee").cast("string").alias("periode")).agg(*_ae_measures())
    total = segments.agg(*_ae_measures()).withColumn("periode", F.lit("TOTAL"))
    return conform(_with_ratio(by_year.unionByName(total)), schemas.AE_SYNTHESE)
