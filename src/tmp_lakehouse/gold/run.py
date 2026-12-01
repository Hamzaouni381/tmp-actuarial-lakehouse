"""Gold layer: read silver, compute every gold table, overwrite them (full recompute)."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import overwrite_table, read_table
from tmp_lakehouse.gold.base import policies_with_insured_and_death
from tmp_lakehouse.gold.inventaire import inventaire_detail, inventaire_synthese


def run_gold(spark: SparkSession, cfg: PipelineConfig) -> dict[str, object]:
    """silver -> gold. Returns the key figures, to compare with the SAS run."""
    root = cfg.lakehouse_dir

    def silver(name: str):
        return read_table(spark, root, "silver", name)

    def write(df, name: str) -> None:
        overwrite_table(df, root, "gold", name)

    base = policies_with_insured_and_death(silver("policies"), silver("insured"), silver("claims"))

    # 02_inventaire.sas
    write(inventaire_detail(base, cfg.valuation_date), "inventaire_detail")
    detail = read_table(spark, root, "gold", "inventaire_detail")  # what was written
    write(inventaire_synthese(detail), "inventaire_synthese")

    totals = detail.agg(
        F.count("*").alias("n"), F.sum("capital_sous_risque").alias("capitaux")
    ).first()
    return {
        "contrats en cours": totals["n"],
        "capitaux sous risque": totals["capitaux"],
    }
