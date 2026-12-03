"""Bronze layer: land the raw CSV files as Delta tables, untouched, with ingestion metadata.

SAS equivalent: the `stg_*` DATA steps of 01_import_qualite.sas (everything read as text).
Bronze never corrects anything: it is the faithful copy of what the source system sent,
so that any silver/gold result can be traced back to the original line.

Columns added to every table:
  _source_file  file the row was read from        (Spark's hidden _metadata column)
  _ingested_at  when this ingestion ran           (same value for every row of a run)
  _line_seq     increasing number in FILE ORDER   (silver uses it to keep the 1st duplicate)
"""

from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import location, overwrite_table, read_table

# Expected header of each raw file (docs/data_model.md), in file order
RAW_COLUMNS: dict[str, tuple[str, ...]] = {
    "insured": ("insured_id", "birth_date", "sex", "smoker", "region"),
    "policies": (
        "policy_id", "insured_id", "product_code", "issue_date", "term_years", "end_date",
        "sum_assured", "premium_frequency", "annual_premium", "status", "lapse_date",
    ),
    "premiums": ("premium_id", "policy_id", "due_date", "amount", "paid_date", "payment_status"),
    "claims": (
        "claim_id", "policy_id", "death_date", "notification_date", "claim_amount",
        "settlement_date", "claim_status",
    ),
    "mortality_table": ("source", "period", "sex", "age", "qx"),
}  # fmt: skip


def string_schema(columns: Sequence[str]) -> StructType:
    """Every column as text: a bad value can never make the ingestion fail or vanish."""
    return StructType([StructField(c, StringType(), nullable=True) for c in columns])


def ingest_csv(spark: SparkSession, path: Path, columns: Sequence[str]) -> DataFrame:
    """Read one raw CSV as text and add the ingestion metadata."""
    raw = (
        spark.read.schema(string_schema(columns))
        .option("header", True)
        # enforceSchema=False: Spark CHECKS the header against the schema and fails if a
        # column is missing or moved, instead of silently reading the wrong column
        .option("enforceSchema", False)
        # Keep "  I0000101 " as it is: trimming is a silver decision, not a bronze one
        .option("ignoreLeadingWhiteSpace", False)
        .option("ignoreTrailingWhiteSpace", False)
        # Default mode PERMISSIVE: a short line gets nulls (like SAS `truncover`)
        .csv(str(path.resolve()))
    )
    return raw.select(
        *columns,
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
        # Unique and increasing in file order for ONE file: Spark splits a file into
        # byte ranges in order, and the id is (partition index, row number in partition)
        F.monotonically_increasing_id().alias("_line_seq"),
    )


def run_bronze(
    spark: SparkSession, cfg: PipelineConfig, tables: Sequence[str] | None = None
) -> dict[str, int]:
    """Ingest raw files into bronze (overwrite = new Delta version). Returns row counts.

    `tables`: a subset (the Databricks Job runs one task per file, in parallel); None = all.
    """
    unknown = set(tables or ()) - RAW_COLUMNS.keys()
    if unknown:
        raise ValueError(f"unknown raw tables {sorted(unknown)}, expected {list(RAW_COLUMNS)}")
    counts: dict[str, int] = {}
    for name, columns in RAW_COLUMNS.items():
        if tables is not None and name not in tables:
            continue
        df = ingest_csv(spark, cfg.raw_dir / f"{name}.csv", columns)
        overwrite_table(df, cfg, "bronze", name)
        counts[name] = read_table(spark, cfg, "bronze", name).count()
    return counts


def report_bronze(counts: dict[str, int], cfg: PipelineConfig) -> str:
    lines = [f"Bronze written to {location(cfg, 'bronze')}:"]
    lines += [f"  {name:<16} {n:>9,} rows" for name, n in counts.items()]
    return "\n".join(lines)
