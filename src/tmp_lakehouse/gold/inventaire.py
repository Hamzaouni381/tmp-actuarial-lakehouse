"""Gold "inventaire": policies in force at the valuation date. Migrated from 02_inventaire.sas.

"In force" is RECOMPUTED from the dates; the `status` column of the source system is
never used (the legacy code trusts dates, not statuses):
    issue_date <= valuation date <= end_date
    and no lapse          on or before the valuation date
    and no valid death    on or before the valuation date
"""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from tmp_lakehouse.common.actuarial import age_at, age_band
from tmp_lakehouse.common.schemas import conform
from tmp_lakehouse.gold import schemas


def inventaire_detail(base: DataFrame, valuation_date: date) -> DataFrame:
    """One row per policy in force. `base` = gold.base.policies_with_insured_and_death().

    Dates stay real dates here; the SAS export wrote them as numbers (days since
    1960-01-01): the phase 4 comparison converts the SAS side, not this table.
    """
    val = F.lit(valuation_date)
    in_force = (
        (F.col("issue_date") <= val)
        & (val <= F.col("end_date"))
        & (F.col("lapse_date").isNull() | (F.col("lapse_date") > val))
        & (F.col("death_date").isNull() | (F.col("death_date") > val))
    )
    age = age_at(F.col("birth_date"), val)
    detail = base.filter(in_force).select(
        "*",
        age.alias("age"),
        age_band(age).alias("tranche_age"),
        F.col("sum_assured").alias("capital_sous_risque"),
        F.col("annual_premium").alias("prime_annuelle"),
    )
    return conform(detail, schemas.INVENTAIRE_DETAIL)


def inventaire_synthese(detail: DataFrame) -> DataFrame:
    """Product x sex x age band: number of policies, sums at risk, premiums, mean age.

    SAS: proc sql; ... count(*), sum(), sum(), mean(age) ... group by ...
    """
    synthese = detail.groupBy("product_code", "sex", "tranche_age").agg(
        F.count("*").alias("nb_contrats"),
        F.sum("capital_sous_risque").alias("capitaux_sous_risque"),
        F.sum("prime_annuelle").alias("primes_annuelles"),
        F.avg("age").alias("age_moyen"),
    )
    return conform(synthese, schemas.INVENTAIRE_SYNTHESE)
