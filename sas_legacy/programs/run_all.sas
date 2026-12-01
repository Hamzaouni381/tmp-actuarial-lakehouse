/*============================================================================
  run_all.sas : runs the whole legacy chain on SAS OnDemand for Academics
  ---------------------------------------------------------------------------
  Expected layout on ODA (Files > Home):
      tmp_lakehouse/
        raw.zip                  <- the 5 CSV of data/raw (zipped, no folder)
        programs/00_setup.sas ... 04_exposition_ae.sas, run_all.sas
  Run: open this file in SAS Studio, then Run (F3).
  Result: tmp_lakehouse/sas_results.zip = outputs/*.csv + logs/run_all.log
          -> download it and extract it into the sas_legacy/ folder of the repo.
  PySpark equivalent (phase 5): the Databricks Job that chains the tasks.
============================================================================*/

%let root = %sysget(HOME)/tmp_lakehouse;

/* Create the logs folder, then send the whole log to a file (kept in Git
   as proof of execution). The Studio log tab stays empty until the end. */
options dlcreatedir;
libname _logs "&root/logs";
libname _logs clear;

proc printto log="&root/logs/run_all.log" new;
run;

%include "&root/programs/00_setup.sas";
%include "&root/programs/01_import_qualite.sas";
%include "&root/programs/02_inventaire.sas";
%include "&root/programs/03_primes_sinistres.sas";
%include "&root/programs/04_exposition_ae.sas";

proc printto;                               /* log back to the Studio tab */
run;

/*----------------------------------------------------------------------------
  Checks shown in the RESULTS tab
----------------------------------------------------------------------------*/
data _log_check;
  infile "&root/logs/run_all.log" truncover;
  input line $char250.;
  if line =: 'ERROR' or line =: 'WARNING' then output;
run;

title1 '1. Lignes ERROR / WARNING du log (doit etre vide)';
proc print data=_log_check noobs;
run;

title1 '2. Controle des volumes (ecart doit valoir 0)';
proc print data=tmp.controle_volumes noobs;
run;

title1 '3. Rejets par table et motif';
proc freq data=tmp.rejets;
  tables table * reason / list nocum nopercent;
run;

title1 '4. Ratio A/E par annee';
proc print data=tmp.ae_synthese noobs;
run;
title1;

/*----------------------------------------------------------------------------
  One zip to download (ODS PACKAGE = SAS's zip writer)
----------------------------------------------------------------------------*/
%macro zip_results(files);
  ods package(res) open nopf;
  %do i = 1 %to %sysfunc(countw(&files));
    %let f = %scan(&files, &i);
    ods package(res) add file="&outdir/&f..csv" path="outputs/";
  %end;
  ods package(res) add file="&root/logs/run_all.log" path="logs/";
  ods package(res) publish archive
      properties(archive_name="sas_results.zip" archive_path="&root");
  ods package(res) close;
%mend zip_results;

%zip_results(controle_volumes rejets inventaire_detail inventaire_synthese
             primes_sinistres_annee sp_rapport exposition_ae ae_synthese)
