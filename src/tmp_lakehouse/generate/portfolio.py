"""Clean portfolio simulation, 100 % DataFrame API.

Pipeline:
  insured   <- spark.range + hash-based draws
  policies  <- explode(sequence(1, n_policies)) per insured
  years     <- explode(sequence(0, term - 1)) per policy, BROADCAST JOIN with qx
  pricing   <- groupBy(policy).avg(q)            -> annual premium
  events    <- death / lapse draws per policy year, WINDOW row_number -> first event
  premiums  <- explode(sequence(0, n_installments)) per policy
  claims    <- reported deaths

Every random draw comes from `common.hashrand` (keyed by business ids), so the result
does not depend on partitioning: same seed -> same data, on any machine.
"""

import math
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from tmp_lakehouse.common.hashrand import categorical, normal, randint, uniform
from tmp_lakehouse.generate.config import GeneratorConfig

MONEY = DecimalType(14, 2)  # never double for money: exact cents


@dataclass(frozen=True)
class Portfolio:
    insured: DataFrame
    policies: DataFrame
    premiums: DataFrame
    claims: DataFrame
    # Internal "truth" (actual death dates, including deaths not yet reported).
    # Not exported: useful for tests and, later, to discuss IBNR.
    simulation: DataFrame


# ---------------------------------------------------------------- insured


def build_insured(spark: SparkSession, cfg: GeneratorConfig) -> DataFrame:
    def u(salt: str) -> Column:
        return uniform(cfg.seed, salt, "insured_num")

    first_age = randint(u("first_age"), cfg.min_issue_age, cfg.max_issue_age)
    return (
        spark.range(1, cfg.n_insured + 1)
        .withColumnRenamed("id", "insured_num")
        .withColumn("insured_id", F.format_string("I%07d", "insured_num"))
        .withColumn(
            "first_issue_date",
            F.date_add(
                F.lit(cfg.issue_start), randint(u("first_issue"), 0, cfg.issue_window_days - 1)
            ),
        )
        # Born first_age years (+0..364 days) before the first policy: exact age at issue
        .withColumn(
            "birth_date",
            F.date_sub(
                F.add_months("first_issue_date", first_age * -12),
                randint(u("birth_offset"), 0, 364),
            ),
        )
        .withColumn(
            "sex",
            categorical(u("sex"), [("F", cfg.female_share), ("M", 1 - cfg.female_share)]),
        )
        .withColumn(
            "smoker",
            categorical(u("smoker"), [("Y", cfg.smoker_share), ("N", 1 - cfg.smoker_share)]),
        )
        .withColumn("region", categorical(u("region"), [(r, 1.0) for r in cfg.regions]))
    )


# ---------------------------------------------------------------- policies


def build_policies(insured: DataFrame, cfg: GeneratorConfig) -> DataFrame:
    if list(cfg.terms) != sorted(cfg.terms):
        raise ValueError("cfg.terms must be sorted ascending")
    keys = ("insured_num", "policy_seq")

    def u(salt: str) -> Column:
        return uniform(cfg.seed, salt, *keys)

    n_policies = F.when(
        uniform(cfg.seed, "second_policy", "insured_num") < cfg.second_policy_share, 2
    ).otherwise(1)

    # Allowed terms keep issue_age + term <= max_end_age. Terms are sorted, so the
    # allowed ones are a prefix of the list: pick an index in [1, n_allowed].
    n_allowed = sum(
        F.when(F.col("issue_age") + t <= cfg.max_end_age, 1).otherwise(0) for t in cfg.terms
    )
    terms = F.array(*[F.lit(t) for t in cfg.terms])
    sum_assured = F.exp(
        F.lit(math.log(cfg.sum_assured_median))
        + cfg.sum_assured_sigma * normal(cfg.seed, "sum_assured", *keys)
    )
    sum_assured = F.least(
        F.greatest(sum_assured, F.lit(cfg.sum_assured_min)), F.lit(cfg.sum_assured_max)
    )

    return (
        insured.withColumn("policy_seq", F.explode(F.sequence(F.lit(1), n_policies)))
        .withColumn(
            "issue_date",
            F.when(F.col("policy_seq") == 1, F.col("first_issue_date")).otherwise(
                F.date_add("first_issue_date", randint(u("second_issue_gap"), 365, 5 * 365))
            ),
        )
        .filter(F.col("issue_date") <= F.lit(cfg.issue_end))
        .withColumn(
            "issue_age", F.floor(F.months_between("issue_date", "birth_date") / 12).cast("int")
        )
        .filter(F.col("issue_age").between(cfg.min_issue_age, cfg.max_issue_age))
        .withColumn("n_allowed_terms", n_allowed)
        .filter(F.col("n_allowed_terms") > 0)
        .withColumn(
            "term_years",
            F.element_at(terms, (F.floor(u("term") * F.col("n_allowed_terms")) + 1).cast("int")),
        )
        .withColumn("policy_id", F.format_string("P%07d%d", "insured_num", "policy_seq"))
        .withColumn("product_code", F.format_string("TMP%02d", "term_years"))
        .withColumn("end_date", F.date_sub(F.add_months("issue_date", F.col("term_years") * 12), 1))
        .withColumn("sum_assured", (F.round(sum_assured / 1000) * 1000).cast(MONEY))
        .withColumn("premium_frequency", categorical(u("frequency"), cfg.frequency_weights))
        .withColumn(
            "freq_months",
            F.when(F.col("premium_frequency") == "M", 1)
            .when(F.col("premium_frequency") == "Q", 3)
            .otherwise(12),
        )
        .drop("n_allowed_terms")
    )


# ---------------------------------------------------------------- policy years & events


def build_policy_years(
    policies: DataFrame, mortality: DataFrame, cfg: GeneratorConfig
) -> DataFrame:
    """One row per policy and policy year, with the yearly death probability."""
    # Mortality table: ~210 rows -> BROADCAST it to every executor instead of shuffling
    # the big side of the join. The plan shows BroadcastHashJoin instead of SortMergeJoin.
    qx = F.broadcast(
        mortality.select(
            "sex",
            F.col("age").alias("attained_age"),
            F.col("qx").cast("double").alias("qx"),
        )
    )
    smoker = F.when(F.col("smoker") == "Y", cfg.smoker_factor).otherwise(1.0)
    return (
        policies.select("policy_id", "issue_date", "issue_age", "term_years", "sex", "smoker")
        .withColumn("policy_year", F.explode(F.sequence(F.lit(0), F.col("term_years") - 1)))
        .withColumn("attained_age", F.col("issue_age") + F.col("policy_year"))
        .join(qx, on=["sex", "attained_age"], how="left")
        .withColumn("q_death", F.least(F.col("qx") * cfg.selection_factor * smoker, F.lit(1.0)))
    )


def first_events(years: DataFrame, cfg: GeneratorConfig) -> DataFrame:
    """Draw death / lapse for each observed policy year; keep the first event per policy."""
    keys = ("policy_id", "policy_year")
    valuation = F.lit(cfg.valuation_date)
    year_start = F.add_months("issue_date", F.col("policy_year") * 12)
    next_start = F.add_months("issue_date", (F.col("policy_year") + 1) * 12)

    events = (
        years.withColumn("year_start", year_start)
        .filter(F.col("year_start") <= valuation)  # years after the valuation date: unknown
        .withColumn("year_days", F.datediff(next_start, F.col("year_start")))
        .withColumn("is_death", uniform(cfg.seed, "death", *keys) < F.col("q_death"))
        .withColumn("is_lapse", uniform(cfg.seed, "lapse", *keys) < cfg.annual_lapse_rate)
        .withColumn(
            "event_type",
            F.when(F.col("is_death"), F.lit("DEATH")).when(F.col("is_lapse"), F.lit("LAPSE")),
        )
        .withColumn(
            "event_date",
            F.date_add(
                "year_start",
                F.floor(uniform(cfg.seed, "event_day", *keys) * F.col("year_days")).cast("int"),
            ),
        )
        .filter(F.col("event_type").isNotNull() & (F.col("event_date") <= valuation))
    )
    # WINDOW FUNCTION: number the events of each policy by date, keep number 1.
    # Unlike groupBy, it keeps the whole row (type + date) of the first event.
    by_policy = Window.partitionBy("policy_id").orderBy("event_date")
    return (
        events.withColumn("event_rank", F.row_number().over(by_policy))
        .filter(F.col("event_rank") == 1)
        .select("policy_id", "event_type", "event_date")
    )


def simulate(policies: DataFrame, years: DataFrame, cfg: GeneratorConfig) -> DataFrame:
    """Policies + premium + first event + status at the valuation date."""
    valuation = F.lit(cfg.valuation_date)

    def u(salt: str) -> Column:
        return uniform(cfg.seed, salt, "policy_id")

    # Pricing: expected yearly death cost averaged over the WHOLE term, plus a loading
    pricing = years.groupBy("policy_id").agg(F.avg("q_death").alias("tariff_q"))
    event = F.col("event_type")

    return (
        policies.join(pricing, "policy_id")
        .join(first_events(years, cfg), "policy_id", "left")
        .withColumn(
            "annual_premium",
            F.round(
                F.col("sum_assured").cast("double") * F.col("tariff_q") * (1 + cfg.premium_loading),
                2,
            ).cast(MONEY),
        )
        .withColumn("death_date", F.when(event == "DEATH", F.col("event_date")))
        .withColumn("lapse_date", F.when(event == "LAPSE", F.col("event_date")))
        .withColumn(
            "notification_date",
            F.date_add(
                "death_date", randint(u("notification"), 1, cfg.max_notification_delay_days)
            ),
        )
        # A death notified after the valuation date is unknown to the insurer (IBNR)
        .withColumn(
            "death_reported", F.coalesce(F.col("notification_date") <= valuation, F.lit(False))
        )
        .withColumn(
            "status",
            F.when(F.col("death_reported"), F.lit("DEATH"))
            .when(F.col("lapse_date").isNotNull(), F.lit("LAPSED"))
            .when(F.col("end_date") < valuation, F.lit("EXPIRED"))
            .otherwise(F.lit("IN_FORCE")),
        )
        .drop("event_type", "event_date")
    )


# ---------------------------------------------------------------- premiums & claims


def build_premiums(sim: DataFrame, cfg: GeneratorConfig) -> DataFrame:
    """One row per premium due date, from issue until the policy stops being billed."""
    valuation = F.lit(cfg.valuation_date)
    reported_death = F.when(F.col("death_reported"), F.col("death_date"))
    # least() ignores nulls: missing lapse/death dates simply do not constrain the stop
    stop = F.least(
        F.col("end_date"),
        valuation,
        F.date_sub("lapse_date", 1),
        F.date_sub(reported_death, 1),
    )
    months_span = (F.year("stop") - F.year("issue_date")) * 12 + (
        F.month("stop") - F.month("issue_date")
    )

    def u(salt: str) -> Column:
        return uniform(cfg.seed, salt, "premium_id")

    paid_candidate = F.date_add(
        "due_date", randint(u("payment_delay"), 0, cfg.max_payment_delay_days)
    )
    unpaid = (
        # Death not yet reported: the system keeps billing, nobody pays
        F.coalesce(F.col("due_date") >= F.col("death_date"), F.lit(False))
        | (u("unpaid") < cfg.unpaid_premium_rate)
        | (F.col("paid_candidate") > valuation)  # paid after the extract: still unpaid
    )
    return (
        sim.withColumn("stop", stop)
        .filter(F.col("stop") >= F.col("issue_date"))
        .withColumn(
            "installment",
            F.explode(F.sequence(F.lit(0), (months_span / F.col("freq_months")).cast("int"))),
        )
        .withColumn(
            "due_date", F.add_months("issue_date", F.col("installment") * F.col("freq_months"))
        )
        .filter(F.col("due_date") <= F.col("stop"))
        .withColumn("premium_id", F.format_string("%s-%03d", "policy_id", "installment"))
        .withColumn(
            "amount",
            F.round(F.col("annual_premium").cast("double") * F.col("freq_months") / 12, 2).cast(
                MONEY
            ),
        )
        .withColumn("paid_candidate", paid_candidate)
        .withColumn("is_unpaid", unpaid)
        .withColumn("paid_date", F.when(~F.col("is_unpaid"), F.col("paid_candidate")))
        .withColumn(
            "payment_status",
            F.when(F.col("is_unpaid"), F.lit("UNPAID")).otherwise(F.lit("PAID")),
        )
        .select("premium_id", "policy_id", "due_date", "amount", "paid_date", "payment_status")
    )


def build_claims(sim: DataFrame, cfg: GeneratorConfig) -> DataFrame:
    valuation = F.lit(cfg.valuation_date)
    settlement = F.date_add(
        "notification_date",
        randint(
            uniform(cfg.seed, "settlement", "policy_id"),
            cfg.min_settlement_delay_days,
            cfg.max_settlement_delay_days,
        ),
    )
    settled = F.col("settlement_candidate") <= valuation
    return (
        sim.filter(F.col("death_reported"))
        .withColumn("claim_id", F.concat(F.lit("C"), F.substring("policy_id", 2, 20)))
        .withColumn("claim_amount", F.col("sum_assured"))
        .withColumn("settlement_candidate", settlement)
        .withColumn("settlement_date", F.when(settled, F.col("settlement_candidate")))
        .withColumn("claim_status", F.when(settled, F.lit("PAID")).otherwise(F.lit("PENDING")))
        .select(
            "claim_id",
            "policy_id",
            "death_date",
            "notification_date",
            "claim_amount",
            "settlement_date",
            "claim_status",
        )
    )


# ---------------------------------------------------------------- entry point


def generate_portfolio(
    spark: SparkSession, cfg: GeneratorConfig, mortality: DataFrame
) -> Portfolio:
    insured = build_insured(spark, cfg)
    policies = build_policies(insured, cfg)
    years = build_policy_years(policies, mortality, cfg)

    missing = years.filter(F.col("qx").isNull()).select("sex", "attained_age").limit(5).collect()
    if missing:
        raise ValueError(f"mortality table has no qx for (sex, age): {missing}")

    # cache(): `sim` feeds policies, premiums and claims. Without it, Spark would
    # recompute the whole lineage (explode, joins, window) for each output.
    sim = simulate(policies, years, cfg).cache()

    return Portfolio(
        insured=insured.select("insured_id", "birth_date", "sex", "smoker", "region"),
        policies=sim.select(
            "policy_id",
            "insured_id",
            "product_code",
            "issue_date",
            "term_years",
            "end_date",
            "sum_assured",
            "premium_frequency",
            "annual_premium",
            "status",
            "lapse_date",
        ),
        premiums=build_premiums(sim, cfg),
        claims=build_claims(sim, cfg),
        simulation=sim,
    )
