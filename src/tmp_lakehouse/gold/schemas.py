"""Output schemas of the gold tables: column names and order of the SAS outputs."""

from collections.abc import Sequence

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
)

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

# 03_primes_sinistres.sas
PRIMES_SINISTRES_ANNEE = _schema(
    ("product_code", STR), ("annee", INT), ("primes_emises", TOTAL),
    ("primes_encaissees", TOTAL), ("nb_sinistres", LONG), ("sinistres", TOTAL),
    ("cumul_primes", TOTAL), ("cumul_sinistres", TOTAL), ("sp", DBL), ("sp_cumule", DBL),
)  # fmt: skip


def sp_rapport_schema(years: Sequence[int]) -> StructType:
    """product_code, sp_2010 ... sp_2025: the columns depend on the configured years."""
    return _schema(("product_code", STR), *[(f"sp_{y}", DBL) for y in years])
