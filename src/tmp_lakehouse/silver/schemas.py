"""Target schemas of the silver tables: the explicit contract that gold relies on."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from tmp_lakehouse.common.schemas import MORTALITY_SCHEMA
from tmp_lakehouse.silver.parsing import AMOUNT


def _schema(*fields: tuple[str, object]) -> StructType:
    return StructType([StructField(name, dtype, nullable=True) for name, dtype in fields])


STR, DATE, INT, LONG = StringType(), DateType(), IntegerType(), LongType()

INSURED = _schema(
    ("insured_id", STR), ("birth_date", DATE), ("sex", STR), ("smoker", STR), ("region", STR)
)  # fmt: skip
POLICIES = _schema(
    ("policy_id", STR), ("insured_id", STR), ("product_code", STR), ("issue_date", DATE),
    ("term_years", INT), ("end_date", DATE), ("sum_assured", AMOUNT), ("premium_frequency", STR),
    ("annual_premium", AMOUNT), ("status", STR), ("lapse_date", DATE),
)  # fmt: skip
PREMIUMS = _schema(
    ("premium_id", STR), ("policy_id", STR), ("due_date", DATE), ("amount", AMOUNT),
    ("paid_date", DATE), ("payment_status", STR),
)  # fmt: skip
CLAIMS = _schema(
    ("claim_id", STR), ("policy_id", STR), ("death_date", DATE), ("notification_date", DATE),
    ("claim_amount", AMOUNT), ("settlement_date", DATE), ("claim_status", STR),
)  # fmt: skip
MORTALITY = MORTALITY_SCHEMA

# Quarantine: one row per rejected raw line, whatever its table
REJETS = _schema(
    ("table", STR), ("row_id", STR), ("reason", STR), ("_line_seq", LONG), ("raw_record", STR)
)  # fmt: skip
CONTROLE_VOLUMES = _schema(
    ("table", STR), ("nb_lus", LONG), ("nb_rejetes", LONG), ("nb_retenus", LONG), ("ecart", LONG)
)  # fmt: skip


def conform(df: DataFrame, schema: StructType) -> DataFrame:
    """Keep exactly the schema's columns, in its order, with its types."""
    return df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])
