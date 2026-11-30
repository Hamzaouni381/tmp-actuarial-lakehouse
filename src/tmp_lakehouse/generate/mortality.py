"""Mortality table: INSEE xlsx -> data/raw/mortality_table.csv, and its Spark reader.

Run (inside Docker, needs Internet):
    python -m tmp_lakehouse.generate.mortality
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType

from tmp_lakehouse.common.io import write_single_csv
from tmp_lakehouse.generate.config import EXTERNAL_DIR, MORTALITY_FILE, RAW_DIR
from tmp_lakehouse.generate.insee import download_dec6, parse_dec6

# Explicit schema: qx as an exact decimal (5 digits = per 100 000), never inferred
MORTALITY_SCHEMA = StructType(
    [
        StructField("source", StringType(), nullable=False),
        StructField("period", StringType(), nullable=False),
        StructField("sex", StringType(), nullable=False),
        StructField("age", IntegerType(), nullable=False),
        StructField("qx", DecimalType(8, 5), nullable=False),
    ]
)


def read_mortality(spark: SparkSession, path: Path) -> DataFrame:
    """Read the mortality CSV with its explicit schema; FAILFAST = error on a bad row."""
    return (
        spark.read.schema(MORTALITY_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(path))
    )


def build_mortality_csv(spark: SparkSession, xlsx_path: Path, out_path: Path) -> DataFrame:
    rows = parse_dec6(xlsx_path)
    df = spark.createDataFrame(rows, schema=MORTALITY_SCHEMA)
    write_single_csv(df, out_path, sort_by=["sex", "age"])
    return df


def main() -> None:
    from tmp_lakehouse.common.spark import get_spark

    xlsx = download_dec6(EXTERNAL_DIR / "insee_dec6_table_mortalite_triennale.xlsx")
    spark = get_spark("generate-mortality")
    out = RAW_DIR / MORTALITY_FILE
    df = build_mortality_csv(spark, xlsx, out)
    print(f"Wrote {out}: {df.count()} rows")
    df.groupBy("sex").agg({"age": "max", "qx": "max"}).orderBy("sex").show()


if __name__ == "__main__":
    main()
