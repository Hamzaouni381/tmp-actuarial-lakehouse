"""run_gold on an EMPTY portfolio: every figure is missing, nothing crashes (SAS shows '.')."""

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.schemas import MORTALITY_SCHEMA
from tmp_lakehouse.common.tables import overwrite_table
from tmp_lakehouse.gold.run import _rounded, report_gold, run_gold
from tmp_lakehouse.silver import schemas


def test_rounded_keeps_a_missing_value_missing():
    assert _rounded(None, 3) is None
    assert _rounded(0.123456, 3) == 0.123


def test_empty_portfolio(spark, tmp_path):
    empty = {
        "insured": schemas.INSURED,
        "policies": schemas.POLICIES,
        "premiums": schemas.PREMIUMS,
        "claims": schemas.CLAIMS,
        "mortality": MORTALITY_SCHEMA,
    }
    for name, schema in empty.items():
        overwrite_table(spark.createDataFrame([], schema), tmp_path, "silver", name)
    cfg = PipelineConfig(lakehouse_dir=tmp_path)

    figures = run_gold(spark, cfg)

    assert figures["contrats en cours"] == 0
    assert figures["capitaux sous risque"] is None  # SUM over 0 rows is NULL, not 0
    assert figures["A/E total"] is None
    assert "n/a" in report_gold(figures, cfg)
