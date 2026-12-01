/*============================================================================
  03_primes_sinistres.sas : premiums, claims and loss ratio (S/P) by year
  ---------------------------------------------------------------------------
  Input : TMP.PREMIUMS, TMP.CLAIMS, TMP.POLICIES
  Output: TMP.PRIMES_SINISTRES_ANNEE  product x year, with cumulative S/P
          TMP.SP_RAPPORT              S/P "wide": one column per year
  PySpark equivalent (phase 3): gold table + window running sums + pivot.

  Definitions:
    primes_emises     = sum of premium amounts, by year of DUE date
    primes_encaissees = same, only premiums with status PAID
    sinistres         = sum of claim amounts, by year of DEATH (incurred)
    S/P               = sinistres / primes_emises
============================================================================*/

/* --- 1. Premiums and claims by product x year (PROC SQL + inner join)
   "calculated" = reuse a column computed in the same SELECT (SAS only)  */
proc sql;
  create table _primes as
  select pol.product_code,
         year(pre.due_date) as annee,
         sum(pre.amount) as primes_emises,
         sum(case when pre.payment_status = 'PAID' then pre.amount else 0 end)
           as primes_encaissees
  from tmp.premiums as pre
       inner join tmp.policies as pol
       on pre.policy_id = pol.policy_id
  group by pol.product_code, calculated annee;

  create table _sinistres as
  select pol.product_code,
         year(clm.death_date) as annee,
         count(*)              as nb_sinistres,
         sum(clm.claim_amount) as sinistres
  from tmp.claims as clm
       inner join tmp.policies as pol
       on clm.policy_id = pol.policy_id
  group by pol.product_code, calculated annee;

  /* FULL JOIN: keep years with premiums but no claim (and the reverse)
     PySpark: primes.join(sinistres, ["product_code", "annee"], "full")  */
  create table _ps as
  select coalesce(p.product_code, s.product_code) as product_code length=10,
         coalesce(p.annee, s.annee)               as annee,
         coalesce(p.primes_emises, 0)             as primes_emises,
         coalesce(p.primes_encaissees, 0)         as primes_encaissees,
         coalesce(s.nb_sinistres, 0)              as nb_sinistres,
         coalesce(s.sinistres, 0)                 as sinistres
  from _primes as p
       full join _sinistres as s
       on p.product_code = s.product_code and p.annee = s.annee
  order by product_code, annee;
quit;

/* --- 2. Yearly and cumulative S/P with RETAIN
   A DATA step reads rows one by one. Normally every variable is reset at
   each new row; RETAIN keeps its value from the previous row.
   BY product_code creates FIRST.product_code = 1 on the first row of each
   product: we restart the running totals there.
   PySpark: F.sum(...).over(Window.partitionBy("product_code")
                                   .orderBy("annee")
                                   .rowsBetween(Window.unboundedPreceding, 0)) */
data tmp.primes_sinistres_annee;
  set _ps;
  by product_code;
  retain cumul_primes cumul_sinistres;

  if first.product_code then do;
    cumul_primes    = 0;
    cumul_sinistres = 0;
  end;
  cumul_primes    = cumul_primes    + primes_emises;
  cumul_sinistres = cumul_sinistres + sinistres;

  if primes_emises > 0 then sp = sinistres / primes_emises;
  else sp = .;                                   /* . = missing in SAS   */
  if cumul_primes > 0 then sp_cumule = cumul_sinistres / cumul_primes;
  else sp_cumule = .;
run;

/* --- 3. Wide report: one row per product, one column per year
   PySpark: df.groupBy("product_code").pivot("annee").agg(F.first("sp")) */
proc transpose data=tmp.primes_sinistres_annee
               out=tmp.sp_rapport(drop=_name_)
               prefix=sp_;
  by product_code;
  id annee;
  var sp;
run;

%export(tmp.primes_sinistres_annee, primes_sinistres_annee)
%export(tmp.sp_rapport, sp_rapport)
