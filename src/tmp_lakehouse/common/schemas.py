"""Schemas and types shared by several packages (generator, silver, gold)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

AMOUNT = DecimalType(14, 2)  # one amount, exact cents: never a double for money
TOTAL = DecimalType(18, 2)  # a sum of amounts (Spark would widen to decimal(24,2))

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


def struct(*fields: tuple[str, DataType]) -> StructType:
    """Compact schema definition: struct(("id", StringType()), ...), all nullable."""
    return StructType([StructField(name, dtype, nullable=True) for name, dtype in fields])


def conform(df: DataFrame, schema: StructType) -> DataFrame:
    """Keep exactly the schema's columns, in its order, with its types."""
    return df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])
