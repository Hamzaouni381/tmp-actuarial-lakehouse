/*============================================================================
  04_exposition_ae.sas : exposure and Actual / Expected (A/E) mortality ratio
  ---------------------------------------------------------------------------
  Input : TMP.POLICIES, TMP.INSURED, TMP.CLAIMS, TMP.MORTALITY (INSEE)
  Output: TMP.EXPOSITION_AE  calendar year x sex x age band
          TMP.AE_SYNTHESE    by calendar year + one TOTAL row
  PySpark equivalent (phase 3): explode(sequence(years)) + broadcast join.

  Definitions:
    exit date       = earliest of lapse date and death date (valid claim)
    observation end = earliest of end_date, valuation date, exit date
    For each calendar year Y from &first_year to &last_year, one SEGMENT:
      start    = max(issue_date, 01/01/Y)
      end      = min(observation end, 31/12/Y)
      exposure = (end - start + 1) / 365.25   in years ("exposition")
      age      = completed years at the START of the segment
      death    = 1 if the death date falls inside the segment
    expected deaths = exposure x qx(sex, age)   (INSEE general population)
    A/E             = actual deaths / expected deaths
============================================================================*/

/* --- 1. Policies + insured + death date (same joins as 02_inventaire) */
proc sort data=tmp.policies out=_pol;
  by insured_id;
run;

data _pol_ins;
  merge _pol(in=in_pol)
        tmp.insured(in=in_ins keep=insured_id birth_date sex);
  by insured_id;
  if in_pol and in_ins;
run;

proc sort data=_pol_ins;
  by policy_id;
run;

proc sort data=tmp.claims(keep=policy_id death_date) out=_deaths;
  by policy_id;
run;

/* --- 2. One row per policy x calendar year: DO loop + OUTPUT
   A DATA step normally writes ONE row per input row. The explicit OUTPUT
   inside the loop writes one row PER ITERATION: one policy becomes up to
   16 rows (2010..2025).
   PySpark: .withColumn("annee", F.explode(F.sequence(first, last)))     */
data _segments;
  merge _pol_ins(in=in_pol) _deaths;
  by policy_id;
  if in_pol;

  sortie  = min(lapse_date, death_date);          /* min() skips missing */
  fin_obs = min(end_date, &val_date, sortie);

  do annee = max(year(issue_date), &first_year)
          to min(year(fin_obs), &last_year);
    debut = max(issue_date, mdy(1, 1, annee));
    fin   = min(fin_obs, mdy(12, 31, annee));
    if fin >= debut then do;
      exposition = (fin - debut + 1) / 365.25;
      %age(age, birth_date, debut)
      deces = (not missing(death_date) and debut <= death_date <= fin);
      output;
    end;
  end;

  format debut fin yymmdd10.;
  keep policy_id sex annee debut fin age exposition deces;
run;

/* --- 3. Attach qx by (sex, age): MERGE = join on two keys
   PySpark: segments.join(F.broadcast(mortality), ["sex", "age"], "left") */
proc sort data=_segments;
  by sex age;
run;

data _segments_qx;
  merge _segments(in=in_seg) tmp.mortality(in=in_mor keep=sex age qx);
  by sex age;
  if in_seg;
  if not in_mor then put 'ERROR: no qx for ' sex= age=;
  deces_attendus = exposition * qx;
run;

/* --- 4. Aggregates */
proc sql;
  create table tmp.exposition_ae as
  select annee,
         sex,
         put(age, agebd.)    as tranche_age length=5,
         count(*)            as nb_segments,
         sum(exposition)     as exposition,
         sum(deces)          as deces_reels,
         sum(deces_attendus) as deces_attendus,
         calculated deces_reels / calculated deces_attendus as ratio_ae
  from _segments_qx
  group by annee, sex, calculated tranche_age
  order by annee, sex, tranche_age;

  /* By year, then a TOTAL row (OUTER UNION CORR = stack by column name) */
  create table tmp.ae_synthese as
  select put(annee, 4.)      as periode length=5,
         sum(exposition)     as exposition,
         sum(deces)          as deces_reels,
         sum(deces_attendus) as deces_attendus,
         calculated deces_reels / calculated deces_attendus as ratio_ae
  from _segments_qx
  group by annee
  outer union corr
  select 'TOTAL'             as periode length=5,
         sum(exposition)     as exposition,
         sum(deces)          as deces_reels,
         sum(deces_attendus) as deces_attendus,
         calculated deces_reels / calculated deces_attendus as ratio_ae
  from _segments_qx
  order by periode;                     /* '2010' ... '2025', then 'TOTAL' */
quit;

%export(tmp.exposition_ae, exposition_ae)
%export(tmp.ae_synthese, ae_synthese)
