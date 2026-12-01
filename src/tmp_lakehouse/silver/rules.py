"""Data-quality rules of 01_import_qualite.sas, translated stage by stage.

Every stage works the same way: it adds a `reason` column (null = the row passes), then
`split()` sends the rows with a reason to the quarantine and keeps the others.
Stages run in the SAS order, so the FIRST failing rule gives the reject reason:

  1. row rules     parse_<table>()  types the raw text, recovers what can be recovered
  2. duplicates    dedup()          same key twice -> later copies rejected (DUPLICATE)
  3. referential   ref_check()      ORPHAN_* (parent id unknown) / REJECTED_PARENT (cascade)
  4. coverage      check_coverage() claims only: death outside [issue_date, end_date]

Rows carry `row_id` (cleaned key), `_line_seq` (bronze) and `raw_record` (the raw line as
JSON) until the end, so that every reject can be traced back to its source line.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from tmp_lakehouse.bronze.ingest import RAW_COLUMNS
from tmp_lakehouse.common.schemas import MORTALITY_SCHEMA
from tmp_lakehouse.silver.parsing import clean_str, parse_amount, parse_date, parse_int

# Columns kept with every row until the final select (see schemas.conform)
TRACE = ("row_id", "_line_seq", "raw_record")


def _raw_record(table: str) -> Column:
    """The raw line as JSON, nulls included: what the source system really sent."""
    cols = RAW_COLUMNS[table]
    return F.to_json(F.struct(*cols), {"ignoreNullFields": "false"}).alias("raw_record")


def _trace(table: str, key: str) -> list[Column]:
    return [clean_str(F.col(key)).alias("row_id"), F.col("_line_seq"), _raw_record(table)]


# --- Stage 1: row rules ------------------------------------------------------------------
# F.when(a, ...).when(b, ...) = SAS `if a then ...; else if b then ...;`: first match wins.


def parse_insured(bronze: DataFrame) -> DataFrame:
    birth_date = parse_date(F.col("birth_date"))
    sex = F.upper(clean_str(F.col("sex")))  # recovered: lowercase
    reason = (
        F.when(clean_str(F.col("birth_date")).isNull(), "MISSING_BIRTH_DATE")
        .when(birth_date.isNull(), "INVALID_DATE")
        .when(sex.isNull(), "MISSING_SEX")
        .when(~sex.isin("F", "M"), "INVALID_SEX")
    )
    return bronze.select(
        clean_str(F.col("insured_id")).alias("insured_id"),  # recovered: spaces
        birth_date.alias("birth_date"),  # recovered: DD/MM/YYYY
        sex.alias("sex"),
        clean_str(F.col("smoker")).alias("smoker"),
        clean_str(F.col("region")).alias("region"),
        *_trace("insured", "insured_id"),
        reason.alias("reason"),
    )


def parse_policies(bronze: DataFrame) -> DataFrame:
    issue_date = parse_date(F.col("issue_date"))
    end_date = parse_date(F.col("end_date"))
    sum_assured = parse_amount(F.col("sum_assured"))
    annual_premium = parse_amount(F.col("annual_premium"))  # recovered: decimal comma
    reason = (
        F.when(issue_date.isNull() | end_date.isNull(), "INVALID_DATE")
        .when(sum_assured.isNull() | (sum_assured <= 0), "NON_POSITIVE_SUM_ASSURED")
        .when(annual_premium.isNull(), "MISSING_AMOUNT")
    )
    return bronze.select(
        clean_str(F.col("policy_id")).alias("policy_id"),
        clean_str(F.col("insured_id")).alias("insured_id"),
        clean_str(F.col("product_code")).alias("product_code"),
        issue_date.alias("issue_date"),
        parse_int(F.col("term_years")).alias("term_years"),
        end_date.alias("end_date"),
        sum_assured.alias("sum_assured"),
        clean_str(F.col("premium_frequency")).alias("premium_frequency"),
        annual_premium.alias("annual_premium"),
        clean_str(F.col("status")).alias("status"),  # kept, but NEVER used by gold
        parse_date(F.col("lapse_date")).alias("lapse_date"),  # invalid -> null, no reject
        *_trace("policies", "policy_id"),
        reason.alias("reason"),
    )


def parse_premiums(bronze: DataFrame) -> DataFrame:
    due_date = parse_date(F.col("due_date"))
    amount = parse_amount(F.col("amount"))
    reason = F.when(due_date.isNull(), "INVALID_DATE").when(amount.isNull(), "MISSING_AMOUNT")
    return bronze.select(
        clean_str(F.col("premium_id")).alias("premium_id"),
        clean_str(F.col("policy_id")).alias("policy_id"),
        due_date.alias("due_date"),
        amount.alias("amount"),
        parse_date(F.col("paid_date")).alias("paid_date"),
        clean_str(F.col("payment_status")).alias("payment_status"),
        *_trace("premiums", "premium_id"),
        reason.alias("reason"),
    )


def parse_claims(bronze: DataFrame) -> DataFrame:
    death_date = parse_date(F.col("death_date"))
    claim_amount = parse_amount(F.col("claim_amount"))
    reason = F.when(death_date.isNull(), "INVALID_DATE").when(
        claim_amount.isNull(), "MISSING_AMOUNT"
    )
    return bronze.select(
        clean_str(F.col("claim_id")).alias("claim_id"),
        clean_str(F.col("policy_id")).alias("policy_id"),
        death_date.alias("death_date"),
        parse_date(F.col("notification_date")).alias("notification_date"),
        claim_amount.alias("claim_amount"),
        parse_date(F.col("settlement_date")).alias("settlement_date"),
        clean_str(F.col("claim_status")).alias("claim_status"),
        *_trace("claims", "claim_id"),
        reason.alias("reason"),
    )


def parse_mortality(bronze: DataFrame) -> DataFrame:
    """Official reference data, no defects expected: a plain cast(), NOT try_cast().

    In ANSI mode a bad value makes cast() raise: the job stops instead of computing
    A/E ratios on a broken life table (SAS: the mortality step has no quality rules either).
    """
    return bronze.select(
        [clean_str(F.col(f.name)).cast(f.dataType).alias(f.name) for f in MORTALITY_SCHEMA]
    )


# --- Generic stages ----------------------------------------------------------------------


def split(df: DataFrame, table: str) -> tuple[DataFrame, DataFrame]:
    """Rows without a reason go on; rows with one go to the quarantine format.

    SAS: one DATA step with two outputs, `if missing(reason) then output ok; else output rej;`
    """
    ok = df.filter(F.col("reason").isNull()).drop("reason")
    rejects = df.filter(F.col("reason").isNotNull()).select(
        F.lit(table).alias("table"), "row_id", "reason", "_line_seq", "raw_record"
    )
    return ok, rejects


def dedup(df: DataFrame, key: str, table: str) -> tuple[DataFrame, DataFrame]:
    """Keep the FIRST row of each key in file order, reject the others as DUPLICATE.

    SAS: proc sort nodupkey dupout=... (keeps the first row of each BY group).
    Spark: row_number() over (partition by key order by _line_seq). dropDuplicates() would
    keep an ARBITRARY row and could not list the rejected ones.
    """
    first_in_file = Window.partitionBy(key).orderBy("_line_seq")
    flagged = df.withColumn(
        "reason", F.when(F.row_number().over(first_in_file) > 1, F.lit("DUPLICATE"))
    )
    return split(flagged, table)


def raw_ids(bronze: DataFrame, key: str) -> DataFrame:
    """Every distinct parent id present in the RAW file, valid or not (SAS %raw_ids)."""
    return bronze.select(clean_str(F.col(key)).alias(key)).distinct()


def ref_check(
    df: DataFrame,
    fk: str,
    parent_raw_ids: DataFrame,
    parent_ok_ids: DataFrame,
    orphan_reason: str,
    table: str,
) -> tuple[DataFrame, DataFrame]:
    """Child rows need a VALID parent.

      fk unknown in the raw parent file   -> orphan_reason   (root cause: bad key)
      fk known, but the parent rejected   -> REJECTED_PARENT (cascade of a parent reject)

    SAS: MERGE child + raw ids (in=in_raw) + valid ids (in=in_ok), `if in_child`.
    Spark: two LEFT joins with a flag column; flag null = no match on that side.
    Parent id sets are small (<= policies): broadcast them, the child is never shuffled.
    Both id sets must be unique per key, or the left joins would duplicate child rows.
    """
    flagged = (
        df.join(F.broadcast(parent_raw_ids.select(fk, F.lit(True).alias("_in_raw"))), fk, "left")
        .join(F.broadcast(parent_ok_ids.select(fk, F.lit(True).alias("_in_ok"))), fk, "left")
        .withColumn(
            "reason",
            F.when(F.col("_in_raw").isNull(), F.lit(orphan_reason)).when(
                F.col("_in_ok").isNull(), F.lit("REJECTED_PARENT")
            ),
        )
        .drop("_in_raw", "_in_ok")
    )
    return split(flagged, table)


def check_coverage(claims: DataFrame, policies: DataFrame) -> tuple[DataFrame, DataFrame]:
    """A death claim is valid only if the death falls within the policy's coverage period."""
    cover = policies.select(
        "policy_id", F.col("issue_date").alias("_issue"), F.col("end_date").alias("_end")
    )
    flagged = (
        claims.join(cover, "policy_id", "left")
        .withColumn(
            "reason",
            F.when(
                ~F.col("death_date").between(F.col("_issue"), F.col("_end")),
                F.lit("DEATH_OUTSIDE_COVERAGE"),
            ),
        )
        .drop("_issue", "_end")
    )
    return split(flagged, "claims")
