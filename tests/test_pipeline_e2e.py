"""End to end: generator (with injected defects) -> bronze -> silver -> gold, run twice.

The defect manifest is the ground truth of data quality: every defect the generator
injected must be found by silver, with the right reason. This is the recall of the
quality rules, measured, not assumed.
"""

import csv
from collections import defaultdict

import pytest
from pyspark.sql import functions as F

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.io import write_single_csv
from tmp_lakehouse.common.tables import read_table
from tmp_lakehouse.generate.run import generate_raw_files
from tmp_lakehouse.pipeline import run_pipeline

# Defects that must send the row to quarantine, with a reason of the same name
REJECTABLE = {
    "DUPLICATE", "MISSING_BIRTH_DATE", "MISSING_SEX", "INVALID_SEX",
    "NON_POSITIVE_SUM_ASSURED", "ORPHAN_INSURED", "MISSING_AMOUNT", "ORPHAN_POLICY",
    "DEATH_OUTSIDE_COVERAGE",
}  # fmt: skip
# Defects that silver must REPAIR: the row is kept (unless its parent was rejected)
RECOVERABLE = {"WHITESPACE_ID", "DATE_FORMAT_DMY", "DECIMAL_COMMA", "LOWERCASE_SEX"}


@pytest.fixture(scope="module")
def e2e(spark, small_cfg, fake_mortality, tmp_path_factory):
    root = tmp_path_factory.mktemp("e2e")
    raw = root / "raw"
    generate_raw_files(spark, small_cfg, fake_mortality, raw)
    write_single_csv(fake_mortality, raw / "mortality_table.csv", sort_by=["sex", "age"])

    cfg = PipelineConfig(raw_dir=raw, lakehouse_dir=root / "lakehouse")
    first = run_pipeline(spark, cfg)
    second = run_pipeline(spark, cfg)  # same input again: must change nothing
    return cfg, first, second


def _silver(spark, cfg, name):
    return read_table(spark, cfg.lakehouse_dir, "silver", name)


def test_volumes_balance(e2e):
    _, first, _ = e2e
    for v in first.silver:
        assert v["ecart"] == 0, v
        assert v["nb_lus"] == first.bronze[v["table"]], v  # silver read all of bronze


def test_every_injected_defect_is_handled(spark, e2e):
    cfg, _, _ = e2e
    # NOT spark.read: Spark silently skips files whose name starts with "_" or "."
    # (hidden in its eyes, like _delta_log or _SUCCESS) and would return 0 rows
    with (cfg.raw_dir / "_defects_manifest.csv").open(encoding="utf-8", newline="") as f:
        manifest = list(csv.DictReader(f))
    reasons = defaultdict(set)  # (table, row_id) -> every reason it was rejected for
    for r in _silver(spark, cfg, "rejets").select("table", "row_id", "reason").collect():
        reasons[(r["table"], r["row_id"])].add(r["reason"])

    assert {m["defect_type"] for m in manifest} >= {"DUPLICATE", "ORPHAN_POLICY"}  # sanity
    missed, wrongly_rejected = [], []
    for m in manifest:
        found = reasons[(m["table"], m["row_id"])]
        if m["defect_type"] in REJECTABLE:
            # A claim's coverage is checked AFTER its parent: a rejected parent comes first
            ok = m["defect_type"] in found or (
                m["defect_type"] == "DEATH_OUTSIDE_COVERAGE" and "REJECTED_PARENT" in found
            )
            if not ok:
                missed.append((tuple(m.values()), found))
        elif m["defect_type"] in RECOVERABLE and found - {"REJECTED_PARENT"}:
            wrongly_rejected.append((tuple(m.values()), found))

    assert missed == [], f"defects not caught: {missed[:10]}"
    assert wrongly_rejected == [], f"recoverable rows rejected: {wrongly_rejected[:10]}"


def test_gold_is_consistent_with_silver(spark, e2e):
    cfg, first, _ = e2e
    claims = _silver(spark, cfg, "claims").count()
    policies = _silver(spark, cfg, "policies").count()
    ae_total = (
        read_table(spark, cfg.lakehouse_dir, "gold", "ae_synthese")
        .filter(F.col("periode") == "TOTAL")
        .first()
    )
    # Every valid claim is a death inside an observed segment: actual deaths = claims
    assert ae_total["deces_reels"] == claims == first.gold["nombre de sinistres"]
    assert 0 < first.gold["contrats en cours"] < policies


def test_rerun_is_idempotent(spark, e2e):
    cfg, first, second = e2e
    assert second.silver == first.silver
    assert second.gold == first.gold
    # The second silver run was a MERGE that found nothing to change: no duplicate key
    policies = _silver(spark, cfg, "policies")
    assert policies.count() == policies.select("policy_id").distinct().count()
