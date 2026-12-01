"""Output schemas of the gold tables: column names and order of the SAS outputs."""

from pyspark.sql.types import DateType, DoubleType, IntegerType, LongType, StringType

from tmp_lakehouse.common.schemas import AMOUNT, TOTAL
from tmp_lakehouse.common.schemas import struct as _schema

STR, DATE, INT, LONG, DBL = StringType(), DateType(), IntegerType(), LongType(), DoubleType()

# 02_inventaire.sas
INVENTAIRE_DETAIL = _schema(
    ("policy_id", STR), ("insured_id", STR), ("product_code", STR), ("issue_date", DATE),
    ("end_date", DATE), ("sex", STR), ("smoker", STR), ("birth_date", DATE), ("age", INT),
    ("tranche_age", STR), ("capital_sous_risque", AMOUNT), ("prime_annuelle", AMOUNT),
)  # fmt: skip
INVENTAIRE_SYNTHESE = _schema(
    ("product_code", STR), ("sex", STR), ("tranche_age", STR), ("nb_contrats", LONG),
    ("capitaux_sous_risque", TOTAL), ("primes_annuelles", TOTAL), ("age_moyen", DBL),
)  # fmt: skip
