"""Silver layer: chain the quality stages in the SAS order, write the tables, check volumes.

build_silver()   pure transformation (bronze DataFrames -> silver DataFrames): unit-tested
volume_control() read = rejected + kept, for every table (SAS controle_volumes)
run_silver()     reads bronze, writes silver (MERGE / overwrite), fails if a volume is off
"""

from collections.abc import Mapping
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from tmp_lakehouse.common.config import PipelineConfig
from tmp_lakehouse.common.tables import merge_table, overwrite_table, read_table
from tmp_lakehouse.silver import schemas
from tmp_lakehouse.silver.rules import (
    check_coverage,
    dedup,
    parse_claims,
    parse_insured,
    parse_mortality,
    parse_policies,
    parse_premiums,
    raw_ids,
    ref_check,
    split,
)

CHECKED_TABLES = ("insured", "policies", "premiums", "claims")  # with quality rules

# Business key of every silver table: the MERGE condition
SILVER_KEYS: dict[str, list[str]] = {
    "insured": ["insured_id"],
    "policies": ["policy_id"],
    "premiums": ["premium_id"],
    "claims": ["claim_id"],
    "mortality": ["sex", "age"],
}


@dataclass(frozen=True)
class SilverTables:
    insured: DataFrame
    policies: DataFrame
    premiums: DataFrame
    claims: DataFrame
    mortality: DataFrame
    rejets: DataFrame

    def entities(self) -> dict[str, DataFrame]:
        """The tables written with MERGE (everything but the quarantine)."""
        return {name: getattr(self, name) for name in SILVER_KEYS}


def build_silver(bronze: Mapping[str, DataFrame]) -> SilverTables:
    """Apply the rules of 01_import_qualite.sas. `bronze` maps a table name to its DataFrame."""
    rejects: list[DataFrame] = []

    def keep(stage: tuple[DataFrame, DataFrame]) -> DataFrame:
        ok, rejected = stage
        rejects.append(rejected)
        return ok

    # 1. INSURED: row rules -> duplicates
    insured = keep(split(parse_insured(bronze["insured"]), "insured"))
    insured = keep(dedup(insured, "insured_id", "insured"))

    # 2. POLICIES: row rules -> duplicates -> parent insured
    policies = keep(split(parse_policies(bronze["policies"]), "policies"))
    policies = keep(dedup(policies, "policy_id", "policies"))
    policies = keep(
        ref_check(
            policies,
            "insured_id",
            raw_ids(bronze["insured"], "insured_id"),
            insured.select("insured_id"),
            "ORPHAN_INSURED",
            "policies",
        )
    )

    # 3. PREMIUMS and 4. CLAIMS: row rules -> duplicates -> parent policy (-> coverage)
    policy_raw_ids = raw_ids(bronze["policies"], "policy_id")
    policy_ok_ids = policies.select("policy_id")

    premiums = keep(split(parse_premiums(bronze["premiums"]), "premiums"))
    premiums = keep(dedup(premiums, "premium_id", "premiums"))
    premiums = keep(
        ref_check(premiums, "policy_id", policy_raw_ids, policy_ok_ids, "ORPHAN_POLICY", "premiums")
    )

    claims = keep(split(parse_claims(bronze["claims"]), "claims"))
    claims = keep(dedup(claims, "claim_id", "claims"))
    claims = keep(
        ref_check(claims, "policy_id", policy_raw_ids, policy_ok_ids, "ORPHAN_POLICY", "claims")
    )
    claims = keep(check_coverage(claims, policies))

    # SAS: SET rej_row_insured rej_dup_insured ... = stack them (unionByName)
    rejets = reduce(DataFrame.unionByName, rejects)

    return SilverTables(
        insured=schemas.conform(insured, schemas.INSURED),
        policies=schemas.conform(policies, schemas.POLICIES),
        premiums=schemas.conform(premiums, schemas.PREMIUMS),
        claims=schemas.conform(claims, schemas.CLAIMS),
        mortality=parse_mortality(bronze["mortality_table"]),
        rejets=schemas.conform(rejets, schemas.REJETS),
    )


def _count_by_table(frames: Mapping[str, DataFrame], alias: str) -> DataFrame:
    """One row per table with its row count, computed by Spark (no Python loop of counts)."""
    tagged = [frames[t].select(F.lit(t).alias("table")) for t in CHECKED_TABLES]
    return reduce(DataFrame.unionByName, tagged).groupBy("table").agg(F.count("*").alias(alias))


def volume_control(
    read: Mapping[str, DataFrame], kept: Mapping[str, DataFrame], rejets: DataFrame
) -> DataFrame:
    """nb_lus = nb_rejetes + nb_retenus for every table: no row is lost or counted twice."""
    nb_rejetes = rejets.groupBy("table").agg(F.count("*").alias("nb_rejetes"))
    volumes = (
        _count_by_table(read, "nb_lus")
        .join(nb_rejetes, "table", "left")  # a table may have no reject at all
        .join(_count_by_table(kept, "nb_retenus"), "table", "left")
        .fillna(0, subset=["nb_rejetes", "nb_retenus"])
        .withColumn("ecart", F.col("nb_lus") - F.col("nb_rejetes") - F.col("nb_retenus"))
    )
    return schemas.conform(volumes, schemas.CONTROLE_VOLUMES)


class VolumeControlError(RuntimeError):
    pass


def assert_volumes_balance(volumes: DataFrame) -> None:
    """SAS: `if ecart ne 0 then put 'ERROR: ...'`. Here the job stops: no silent data loss."""
    bad = volumes.filter(F.col("ecart") != 0).collect()
    if bad:
        detail = ", ".join(f"{r['table']}: ecart={r['ecart']}" for r in bad)
        raise VolumeControlError(f"volume control failed ({detail})")


def run_silver(spark: SparkSession, cfg: PipelineConfig) -> list[dict]:
    """bronze -> silver. Returns the volume control rows (for the summary)."""
    root = cfg.lakehouse_dir
    bronze = {
        name: read_table(spark, root, "bronze", name)
        for name in (*CHECKED_TABLES, "mortality_table")
    }
    silver = build_silver(bronze)

    # 1. Check BEFORE writing: a failed control must leave the silver tables untouched,
    #    otherwise any later reader (gold run alone, an analyst) would see unchecked data
    assert_volumes_balance(volume_control(bronze, silver.entities(), silver.rejets))

    for name, df in silver.entities().items():
        merge_table(df, root, "silver", name, SILVER_KEYS[name])
    # The quarantine is the report of THIS run: replaced, not merged
    overwrite_table(silver.rejets, root, "silver", "rejets")

    # 2. Check AGAIN on what was really WRITTEN (a MERGE bug would show here), then
    #    persist the report
    written = {name: read_table(spark, root, "silver", name) for name in CHECKED_TABLES}
    volumes = volume_control(bronze, written, read_table(spark, root, "silver", "rejets"))
    rows = [r.asDict() for r in volumes.orderBy("table").collect()]
    assert_volumes_balance(volumes)
    overwrite_table(volumes, root, "silver", "controle_volumes")
    return rows


def report_silver(volumes: list[dict], cfg: PipelineConfig) -> str:
    lines = [
        f"Silver written to {cfg.lakehouse_dir / 'silver'}. Volume control:",
        f"  {'table':<10} {'nb_lus':>9} {'nb_rejetes':>11} {'nb_retenus':>11} {'ecart':>6}",
    ]
    lines += [
        f"  {v['table']:<10} {v['nb_lus']:>9,} {v['nb_rejetes']:>11,} "
        f"{v['nb_retenus']:>11,} {v['ecart']:>6}"
        for v in volumes
    ]
    lines.append(f"  total rejects: {sum(v['nb_rejetes'] for v in volumes):,}")
    return "\n".join(lines)
