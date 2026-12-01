"""Target schemas of the silver tables: the explicit contract that gold relies on."""

from pyspark.sql.types import DateType, IntegerType, LongType, StringType

from tmp_lakehouse.common.schemas import AMOUNT, MORTALITY_SCHEMA, conform
from tmp_lakehouse.common.schemas import struct as _schema

__all__ = ["conform"]  # re-exported: silver code calls schemas.conform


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
