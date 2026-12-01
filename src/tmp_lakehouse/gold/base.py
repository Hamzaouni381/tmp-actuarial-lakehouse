"""Join shared by 02_inventaire.sas and 04_exposition_ae.sas.

SAS (both programs, step 1):
    merge _pol(in=in_pol) tmp.insured(in=in_ins); by insured_id; if in_pol and in_ins;
    merge _pol_ins(in=in_pol) _deaths;            by policy_id;  if in_pol;
"""

from pyspark.sql import DataFrame


def policies_with_insured_and_death(
    policies: DataFrame, insured: DataFrame, claims: DataFrame
) -> DataFrame:
    """Every policy + its insured's birth date, sex, smoker flag + the valid death date.

    inner join on insured : a policy without insured is dropped (cannot happen after silver)
    left join on claims   : most policies have no claim -> death_date null
    """
    return policies.join(
        insured.select("insured_id", "birth_date", "sex", "smoker"), "insured_id", "inner"
    ).join(claims.select("policy_id", "death_date"), "policy_id", "left")
