"""Gold layer: read silver, compute every gold table, overwrite them (full recompute)."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import overwrite_table, read_table
from tmp_lakehouse.gold.base import policies_with_insured_and_death
from tmp_lakehouse.gold.exposition_ae import ae_synthese, exposition_ae, exposition_segments
from tmp_lakehouse.gold.inventaire import inventaire_detail, inventaire_synthese
from tmp_lakehouse.gold.primes_sinistres import primes_sinistres_annee, sp_rapport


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

    # 03_primes_sinistres.sas (Spark SQL + pivot)
    write(
        primes_sinistres_annee(spark, silver("premiums"), silver("policies"), silver("claims")),
        "primes_sinistres_annee",
    )
    ps = read_table(spark, root, "gold", "primes_sinistres_annee")
    write(sp_rapport(ps, cfg.years), "sp_rapport")

    # 04_exposition_ae.sas
    segments_df = exposition_segments(
        base, silver("mortality"), cfg.valuation_date, cfg.first_year, cfg.last_year
    )
    write(segments_df, "exposition_segments")
    segments = read_table(spark, root, "gold", "exposition_segments")
    missing_qx = segments.filter(F.col("qx").isNull()).count()
    if missing_qx:  # SAS: put 'ERROR: no qx for ' sex= age=;
        raise ValueError(f"{missing_qx} exposure segments have no qx in the mortality table")
    write(exposition_ae(segments), "exposition_ae")
    write(ae_synthese(segments), "ae_synthese")
    ae_total = read_table(spark, root, "gold", "ae_synthese").filter("periode = 'TOTAL'").first()

    inv = detail.agg(
        F.count("*").alias("n"), F.sum("capital_sous_risque").alias("capitaux")
    ).first()
    ps_totals = ps.agg(
        F.count("*").alias("lignes"),
        F.sum("primes_emises").alias("primes"),
        F.sum("nb_sinistres").alias("nb_sinistres"),
        F.sum("sinistres").alias("sinistres"),
    ).first()
    return {
        "contrats en cours": inv["n"],
        "capitaux sous risque": inv["capitaux"],
        "lignes produit x annee": ps_totals["lignes"],
        "primes emises": ps_totals["primes"],
        "nombre de sinistres": ps_totals["nb_sinistres"],
        "montant des sinistres": ps_totals["sinistres"],
        "segments d'exposition": segments.count(),
        "exposition (annees)": round(ae_total["exposition"], 3),
        "deces reels": ae_total["deces_reels"],
        "deces attendus": round(ae_total["deces_attendus"], 3),
        "A/E total": round(ae_total["ratio_ae"], 5),
    }


def report_gold(figures: dict[str, object], cfg: PipelineConfig) -> str:
    lines = [f"Gold written to {cfg.lakehouse_dir / 'gold'}. Key figures:"]
    lines += [f"  {name:<24} {value:>18,}" for name, value in figures.items()]
    return "\n".join(lines)
