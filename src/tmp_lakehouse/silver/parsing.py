"""Value parsers: raw text -> typed value, or null when the text is unusable.

SAS equivalents: the %parse_date / %parse_num macros of 01_import_qualite.sas.

Two traps when translating SAS to Spark:
  * In SAS a blank string IS a missing value. In Spark "" and "  " are NOT null.
    -> clean_str() turns blank strings into null before any test.
  * Spark 4 runs in ANSI mode: to_date("abc") or cast("abc" as decimal) RAISES an error
    (it would stop the whole job). SAS `input(x, ?? fmt.)` just returns missing.
    -> try_to_date / try_cast return null instead, like SAS.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

AMOUNT = DecimalType(14, 2)  # exact cents, up to 999 billion: never a double for money


def clean_str(c: Column) -> Column:
    """SAS strip(): trim spaces; a blank result becomes null (SAS missing)."""
    return F.nullif(F.trim(c), F.lit(""))


def parse_date(c: Column) -> Column:
    """'DD/MM/YYYY' if the text contains '/', otherwise 'YYYY-MM-DD'. Invalid -> null."""
    s = clean_str(c)
    return F.when(F.instr(s, "/") > 0, F.try_to_date(s, "dd/MM/yyyy")).otherwise(
        F.try_to_date(s, "yyyy-MM-dd")
    )


def parse_amount(c: Column) -> Column:
    """'1234,56' or '1234.56' -> Decimal(14,2). Invalid -> null (SAS translate + best32.)."""
    return F.regexp_replace(clean_str(c), ",", ".").try_cast(AMOUNT)


def parse_int(c: Column) -> Column:
    return clean_str(c).try_cast("int")
