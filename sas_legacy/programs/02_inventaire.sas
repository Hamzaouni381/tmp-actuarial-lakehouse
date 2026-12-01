/*============================================================================
  02_inventaire.sas : policies in force at the valuation date (&val_date)
  ---------------------------------------------------------------------------
  Input : TMP.POLICIES, TMP.INSURED, TMP.CLAIMS
  Output: TMP.INVENTAIRE_DETAIL   one row per policy in force
          TMP.INVENTAIRE_SYNTHESE product x sex x age band
  PySpark equivalent (phase 3): gold table "inventaire".

  Rule: "in force" is RECOMPUTED from the dates; the STATUS field of the
  source system is never used (legacy code trusts dates, not statuses):
     issue_date <= valuation date <= end_date
     and no lapse  on or before the valuation date
     and no valid death claim on or before the valuation date
============================================================================*/

/* --- 1. Policies + insured (MERGE needs both tables sorted by the key)
   PySpark: policies.join(insured, "insured_id", "inner")                 */
proc sort data=tmp.policies out=_pol;
  by insured_id;
run;

data _pol_ins;
  merge _pol(in=in_pol)
        tmp.insured(in=in_ins keep=insured_id birth_date sex smoker);
  by insured_id;
  if in_pol and in_ins;                   /* inner join                  */
run;

/* --- 2. + death date of the valid claim (at most one claim per policy)
   PySpark: .join(claims.select("policy_id", "death_date"), "policy_id", "left") */
proc sort data=_pol_ins;
  by policy_id;
run;

proc sort data=tmp.claims(keep=policy_id death_date) out=_deaths;
  by policy_id;
run;

data tmp.inventaire_detail;
  merge _pol_ins(in=in_pol) _deaths;
  by policy_id;
  if in_pol;                              /* left join                   */

  /* In SAS a comparison is worth 1 (true) or 0 (false) */
  en_cours = (issue_date <= &val_date <= end_date)
             and (missing(lapse_date) or lapse_date > &val_date)
             and (missing(death_date) or death_date > &val_date);
  if en_cours;                            /* PySpark: .filter(...)       */

  %age(age, birth_date, &val_date)
  length tranche_age $5;
  tranche_age = put(age, agebd.);         /* PROC FORMAT lookup          */

  capital_sous_risque = sum_assured;
  prime_annuelle      = annual_premium;

  keep policy_id insured_id product_code sex smoker
       birth_date issue_date end_date
       age tranche_age capital_sous_risque prime_annuelle;
run;

/* --- 3. Summary: PROC SQL is (almost) standard SQL
   PySpark: df.groupBy(...).agg(F.count, F.sum, F.avg)                    */
proc sql;
  create table tmp.inventaire_synthese as
  select product_code,
         sex,
         tranche_age,
         count(*)                 as nb_contrats,
         sum(capital_sous_risque) as capitaux_sous_risque,
         sum(prime_annuelle)      as primes_annuelles,
         mean(age)                as age_moyen
  from tmp.inventaire_detail
  group by product_code, sex, tranche_age
  order by product_code, sex, tranche_age;
quit;

/* Dates of the detail are exported as RAW SAS numbers (days since
   01/01/1960), like an old extract: the non-regression phase converts them */
proc sort data=tmp.inventaire_detail;
  by policy_id;
run;

%export(tmp.inventaire_detail, inventaire_detail)
%export(tmp.inventaire_synthese, inventaire_synthese)
