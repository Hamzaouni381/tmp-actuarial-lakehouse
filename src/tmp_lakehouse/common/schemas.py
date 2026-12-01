"""Schemas shared by several packages (generator and pipeline)."""

from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType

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
