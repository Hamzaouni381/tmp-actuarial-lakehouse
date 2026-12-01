/*============================================================================
  01_import_qualite.sas : read the raw CSV, apply data-quality rules
  ---------------------------------------------------------------------------
  Input : &root/raw.zip (insured, policies, premiums, claims, mortality_table)
  Output: TMP.INSURED, TMP.POLICIES, TMP.PREMIUMS, TMP.CLAIMS, TMP.MORTALITY
          TMP.REJETS (table, row_id, reason), TMP.CONTROLE_VOLUMES
  PySpark equivalent (phase 3): bronze -> silver + quarantine.

  Order of the rules (the FIRST failing rule gives the reject reason):
    1. row rules     : parse types, recover what can be recovered, reject the rest
    2. deduplication : same key twice -> the 2nd copy is rejected (DUPLICATE)
    3. referential   : child without a valid parent -> rejected
                       ORPHAN_*        : parent id unknown in the raw file
                       REJECTED_PARENT : parent exists but was rejected (cascade)
    4. claims only   : death outside the policy coverage period
============================================================================*/

/* --- Helpers -------------------------------------------------------------
   %parse_date : 'YYYY-MM-DD' or 'DD/MM/YYYY' -> SAS date (days since 1960)
                 The "??" modifier = no error in the log if the text is bad:
                 the result is just missing (PySpark: to_date returns null).
   %parse_num  : '1234,56' or '1234.56' -> number (TRANSLATE , -> .)      */
%macro parse_date(var, raw);
  if index(&raw, '/') > 0 then &var = input(strip(&raw), ?? ddmmyy10.);
  else &var = input(strip(&raw), ?? yymmdd10.);
  format &var yymmdd10.;
%mend parse_date;

%macro parse_num(var, raw);
  &var = input(translate(strip(&raw), '.', ','), ?? best32.);
%mend parse_num;

/* %dedup : keep the first row per key, send the others to the rejects
   PySpark: dropDuplicates([key]) + the dropped rows to quarantine        */
%macro dedup(t, key);
  proc sort data=ok_&t out=dedup_&t nodupkey dupout=dup_&t;
    by &key;
  run;

  data rej_dup_&t(keep=table row_id reason);
    set dup_&t;
    length table $10 row_id $20 reason $30;
    table  = "&t";
    row_id = &key;
    reason = 'DUPLICATE';
  run;
%mend dedup;

/* %ref_check : MERGE the child with (a) every parent id present in the raw
   file and (b) the parent ids that passed the checks.
   MERGE + IN= flags = a join where we know which side each row came from.
   PySpark: child.join(parent_ok, fk, "left_anti") for the rejects        */
%macro ref_check(child, id, fk, parent_raw_ids, parent_ok, orphan_reason);
  proc sort data=dedup_&child;
    by &fk;
  run;

  data okref_&child(drop=table row_id reason)
       rej_ref_&child(keep=table row_id reason);
    merge dedup_&child(in=in_child)
          &parent_raw_ids(in=in_raw keep=&fk)
          &parent_ok(in=in_ok keep=&fk);
    by &fk;
    if in_child;                           /* left join on the child      */
    length table $10 row_id $20 reason $30;
    table  = "&child";
    row_id = &id;
    if not in_raw then reason = "&orphan_reason";
    else if not in_ok then reason = 'REJECTED_PARENT';
    if missing(reason) then output okref_&child;
    else output rej_ref_&child;
  run;
%mend ref_check;

/* %raw_ids : distinct parent ids as they appear in the raw file (trimmed) */
%macro raw_ids(t, key);
  data ids_&t(keep=&key);
    set stg_&t;
    length &key $20;
    &key = strip(raw_&key);
  run;

  proc sort data=ids_&t nodupkey;
    by &key;
  run;
%mend raw_ids;


/*============================================================================
  1. INSURED
============================================================================*/
/* FILENAME ZIP reads one member of the zip without unzipping it */
filename f_ins zip "&rawzip" member="insured.csv";

/* Read everything as TEXT first: a bad value cannot crash the import.
   DSD = comma-separated, quotes handled, empty field = missing.
   PySpark: spark.read.csv(..., schema=all strings)                       */
data stg_insured;
  infile f_ins dsd firstobs=2 truncover;
  length raw_insured_id $40 raw_birth_date $20 raw_sex $10
         raw_smoker $10 raw_region $10;
  input raw_insured_id raw_birth_date raw_sex raw_smoker raw_region;
run;

/* One DATA step, TWO output tables: valid rows / rejected rows.
   PySpark: two filters on the same DataFrame                             */
data ok_insured(keep=insured_id birth_date sex smoker region)
     rej_row_insured(keep=table row_id reason);
  set stg_insured;
  length table $10 row_id $20 reason $30
         insured_id $20 sex $10 smoker $10 region $10;
  table = 'insured';

  insured_id = strip(raw_insured_id);           /* recovered: spaces      */
  row_id     = insured_id;
  %parse_date(birth_date, raw_birth_date)        /* recovered: DD/MM/YYYY  */
  sex    = upcase(strip(raw_sex));               /* recovered: lowercase   */
  smoker = strip(raw_smoker);
  region = strip(raw_region);

  if missing(raw_birth_date)   then reason = 'MISSING_BIRTH_DATE';
  else if missing(birth_date)  then reason = 'INVALID_DATE';
  else if missing(sex)         then reason = 'MISSING_SEX';
  else if sex not in ('F','M') then reason = 'INVALID_SEX';

  if missing(reason) then output ok_insured;
  else output rej_row_insured;
run;

%dedup(insured, insured_id)
%raw_ids(insured, insured_id)


/*============================================================================
  2. POLICIES
============================================================================*/
filename f_pol zip "&rawzip" member="policies.csv";

data stg_policies;
  infile f_pol dsd firstobs=2 truncover;
  length raw_policy_id $40 raw_insured_id $40 raw_product_code $10
         raw_issue_date $20 raw_term_years $10 raw_end_date $20
         raw_sum_assured $30 raw_premium_frequency $5 raw_annual_premium $30
         raw_status $20 raw_lapse_date $20;
  input raw_policy_id raw_insured_id raw_product_code raw_issue_date
        raw_term_years raw_end_date raw_sum_assured raw_premium_frequency
        raw_annual_premium raw_status raw_lapse_date;
run;

data ok_policies(keep=policy_id insured_id product_code issue_date term_years
                      end_date sum_assured premium_frequency annual_premium
                      status lapse_date)
     rej_row_policies(keep=table row_id reason);
  set stg_policies;
  length table $10 row_id $20 reason $30
         policy_id insured_id $20 product_code $10 premium_frequency $5
         status $20;
  table = 'policies';

  policy_id    = strip(raw_policy_id);
  row_id       = policy_id;
  insured_id   = strip(raw_insured_id);
  product_code = strip(raw_product_code);
  %parse_date(issue_date, raw_issue_date)
  %parse_date(end_date,   raw_end_date)
  %parse_date(lapse_date, raw_lapse_date)
  term_years = input(strip(raw_term_years), ?? best32.);
  %parse_num(sum_assured,    raw_sum_assured)    /* recovered: comma      */
  %parse_num(annual_premium, raw_annual_premium)
  premium_frequency = strip(raw_premium_frequency);
  status            = strip(raw_status);

  if missing(issue_date) or missing(end_date)        then reason = 'INVALID_DATE';
  else if missing(sum_assured) or sum_assured <= 0    then reason = 'NON_POSITIVE_SUM_ASSURED';
  else if missing(annual_premium)                     then reason = 'MISSING_AMOUNT';

  if missing(reason) then output ok_policies;
  else output rej_row_policies;
run;

%dedup(policies, policy_id)
%raw_ids(policies, policy_id)
%ref_check(policies, policy_id, insured_id, ids_insured, dedup_insured, ORPHAN_INSURED)

proc sort data=okref_policies out=final_policies;
  by policy_id;
run;


/*============================================================================
  3. PREMIUMS
============================================================================*/
filename f_pre zip "&rawzip" member="premiums.csv";

data stg_premiums;
  infile f_pre dsd firstobs=2 truncover;
  length raw_premium_id $40 raw_policy_id $40 raw_due_date $20
         raw_amount $30 raw_paid_date $20 raw_payment_status $20;
  input raw_premium_id raw_policy_id raw_due_date raw_amount
        raw_paid_date raw_payment_status;
run;

data ok_premiums(keep=premium_id policy_id due_date amount paid_date payment_status)
     rej_row_premiums(keep=table row_id reason);
  set stg_premiums;
  length table $10 row_id $20 reason $30
         premium_id policy_id $20 payment_status $20;
  table = 'premiums';

  premium_id = strip(raw_premium_id);
  row_id     = premium_id;
  policy_id  = strip(raw_policy_id);
  %parse_date(due_date,  raw_due_date)
  %parse_date(paid_date, raw_paid_date)
  %parse_num(amount, raw_amount)
  payment_status = strip(raw_payment_status);

  if missing(due_date)    then reason = 'INVALID_DATE';
  else if missing(amount) then reason = 'MISSING_AMOUNT';

  if missing(reason) then output ok_premiums;
  else output rej_row_premiums;
run;

%dedup(premiums, premium_id)
%ref_check(premiums, premium_id, policy_id, ids_policies, final_policies, ORPHAN_POLICY)


/*============================================================================
  4. CLAIMS
============================================================================*/
filename f_clm zip "&rawzip" member="claims.csv";

data stg_claims;
  infile f_clm dsd firstobs=2 truncover;
  length raw_claim_id $40 raw_policy_id $40 raw_death_date $20
         raw_notification_date $20 raw_claim_amount $30
         raw_settlement_date $20 raw_claim_status $20;
  input raw_claim_id raw_policy_id raw_death_date raw_notification_date
        raw_claim_amount raw_settlement_date raw_claim_status;
run;

data ok_claims(keep=claim_id policy_id death_date notification_date
                    claim_amount settlement_date claim_status)
     rej_row_claims(keep=table row_id reason);
  set stg_claims;
  length table $10 row_id $20 reason $30
         claim_id policy_id $20 claim_status $20;
  table = 'claims';

  claim_id  = strip(raw_claim_id);
  row_id    = claim_id;
  policy_id = strip(raw_policy_id);
  %parse_date(death_date,        raw_death_date)
  %parse_date(notification_date, raw_notification_date)
  %parse_date(settlement_date,   raw_settlement_date)
  %parse_num(claim_amount, raw_claim_amount)
  claim_status = strip(raw_claim_status);

  if missing(death_date)        then reason = 'INVALID_DATE';
  else if missing(claim_amount) then reason = 'MISSING_AMOUNT';

  if missing(reason) then output ok_claims;
  else output rej_row_claims;
run;

%dedup(claims, claim_id)
%ref_check(claims, claim_id, policy_id, ids_policies, final_policies, ORPHAN_POLICY)

/* Coverage: the death must fall between issue_date and end_date.
   PySpark: join with policies, then filter(~death_date.between(...))    */
data final_claims(drop=_issue _end table row_id reason)
     rej_cov_claims(keep=table row_id reason);
  merge okref_claims(in=in_claim)
        final_policies(in=in_pol keep=policy_id issue_date end_date
                       rename=(issue_date=_issue end_date=_end));
  by policy_id;
  if in_claim;
  length table $10 row_id $20 reason $30;
  if _issue <= death_date <= _end then output final_claims;
  else do;
    table  = 'claims';
    row_id = claim_id;
    reason = 'DEATH_OUTSIDE_COVERAGE';
    output rej_cov_claims;
  end;
run;


/*============================================================================
  5. MORTALITY TABLE (official INSEE reference: no defects injected)
============================================================================*/
filename f_mor zip "&rawzip" member="mortality_table.csv";

data tmp.mortality;
  infile f_mor dsd firstobs=2 truncover;
  length source $20 period $10 sex $10;
  input source period sex age qx;
run;

proc sort data=tmp.mortality;
  by sex age;
run;


/*============================================================================
  6. FINAL TABLES, REJECTS, VOLUME CONTROL
============================================================================*/
proc sort data=dedup_insured  out=tmp.insured;  by insured_id; run;
proc sort data=final_policies out=tmp.policies; by policy_id;  run;
proc sort data=okref_premiums out=tmp.premiums; by premium_id; run;
proc sort data=final_claims   out=tmp.claims;   by claim_id;   run;

/* SET with several tables = stack them (PySpark: unionByName) */
data tmp.rejets;
  length table $10 row_id $20 reason $30;
  set rej_row_insured  rej_dup_insured
      rej_row_policies rej_dup_policies rej_ref_policies
      rej_row_premiums rej_dup_premiums rej_ref_premiums
      rej_row_claims   rej_dup_claims   rej_ref_claims   rej_cov_claims;
run;

proc sort data=tmp.rejets;
  by table row_id reason;
run;

/* Volume control: every raw row is either rejected or kept, never both */
proc datasets lib=work nolist nowarn;     /* nowarn: no WARNING if absent */
  delete controle_volumes;
quit;

%macro volumes(t);
  proc sql noprint;
    select count(*) into :n_read trimmed from stg_&t;
    select count(*) into :n_rej  trimmed from tmp.rejets where table = "&t";
    select count(*) into :n_kept trimmed from tmp.&t;
  quit;

  data _vol;
    length table $10;
    table      = "&t";
    nb_lus     = &n_read;
    nb_rejetes = &n_rej;
    nb_retenus = &n_kept;
    ecart      = nb_lus - nb_rejetes - nb_retenus;   /* must be 0 */
  run;

  proc append base=controle_volumes data=_vol;
  run;
%mend volumes;

%volumes(insured)
%volumes(policies)
%volumes(premiums)
%volumes(claims)

data tmp.controle_volumes;
  set controle_volumes;
  if ecart ne 0 then put 'ERROR: volume control failed for ' table= ecart=;
run;

%export(tmp.controle_volumes, controle_volumes)
%export(tmp.rejets, rejets)
