"""Business invariants of the CLEAN portfolio (before defect injection)."""

from chispa import assert_df_equality
from pyspark.sql import functions as F

STATUSES = {"IN_FORCE", "LAPSED", "DEATH", "EXPIRED"}


def violations(df, condition) -> int:
    """Number of rows breaking a rule: every invariant below must return 0."""
    return df.filter(condition).count()


def test_ids_are_unique(small_portfolio):
    p = small_portfolio
    for df, key in [
        (p.insured, "insured_id"),
        (p.policies, "policy_id"),
        (p.premiums, "premium_id"),
        (p.claims, "claim_id"),
    ]:
        assert df.count() == df.select(key).distinct().count(), key


def test_foreign_keys_are_valid(small_portfolio):
    p = small_portfolio
    # left_anti join = rows of the left side WITHOUT a match on the right side
    assert p.policies.join(p.insured, "insured_id", "left_anti").count() == 0
    assert p.premiums.join(p.policies, "policy_id", "left_anti").count() == 0
    assert p.claims.join(p.policies, "policy_id", "left_anti").count() == 0


def test_policy_rules(small_portfolio, small_cfg):
    cfg = small_cfg
    pol = small_portfolio.policies.join(
        small_portfolio.insured.select("insured_id", "birth_date"), "insured_id"
    )
    age = F.floor(F.months_between("issue_date", "birth_date") / 12)
    expected_end = F.date_sub(F.add_months("issue_date", F.col("term_years") * 12), 1)

    assert pol.count() > small_cfg.n_insured  # some insured hold two policies
    assert violations(pol, ~age.between(cfg.min_issue_age, cfg.max_issue_age)) == 0
    assert violations(pol, age + F.col("term_years") > cfg.max_end_age) == 0
    assert violations(pol, F.col("end_date") != expected_end) == 0
    assert violations(pol, F.col("product_code") != F.format_string("TMP%02d", "term_years")) == 0
    assert violations(pol, F.col("issue_date") > F.lit(cfg.valuation_date)) == 0
    assert violations(pol, F.col("annual_premium") <= 0) == 0
    assert (
        violations(pol, ~F.col("sum_assured").between(cfg.sum_assured_min, cfg.sum_assured_max))
        == 0
    )


def test_status_is_consistent(small_portfolio, small_cfg):
    pol = small_portfolio.policies
    statuses = {r.status for r in pol.select("status").distinct().collect()}
    assert statuses <= STATUSES
    assert {"IN_FORCE", "LAPSED", "DEATH"} <= statuses
    is_lapsed = F.col("status") == "LAPSED"
    assert violations(pol, is_lapsed != F.col("lapse_date").isNotNull()) == 0
    assert violations(pol, F.col("lapse_date") > F.lit(small_cfg.valuation_date)) == 0
    expired = (F.col("status") == "EXPIRED") & (
        F.col("end_date") >= F.lit(small_cfg.valuation_date)
    )
    assert violations(pol, expired) == 0


def test_premiums_stay_in_the_billing_period(small_portfolio, small_cfg):
    p = small_portfolio
    prem = p.premiums.join(
        p.policies.select("policy_id", "issue_date", "end_date", "lapse_date"), "policy_id"
    ).join(p.claims.select("policy_id", "death_date"), "policy_id", "left")
    valuation = F.lit(small_cfg.valuation_date)

    assert prem.count() > 0
    assert violations(prem, F.col("due_date") < F.col("issue_date")) == 0
    assert violations(prem, F.col("due_date") > F.col("end_date")) == 0
    assert violations(prem, F.col("due_date") > valuation) == 0
    assert violations(prem, F.col("due_date") >= F.col("lapse_date")) == 0
    assert violations(prem, F.col("due_date") >= F.col("death_date")) == 0

    paid = F.col("payment_status") == "PAID"
    assert violations(prem, paid & F.col("paid_date").isNull()) == 0
    assert violations(prem, paid & (F.col("paid_date") < F.col("due_date"))) == 0
    assert violations(prem, paid & (F.col("paid_date") > valuation)) == 0
    assert violations(prem, ~paid & F.col("paid_date").isNotNull()) == 0


def test_claims_match_reported_deaths(small_portfolio, small_cfg):
    p = small_portfolio
    assert p.claims.count() > 0

    # Exactly one claim per policy in status DEATH, and vice versa
    death_policies = p.policies.filter(F.col("status") == "DEATH").select("policy_id")
    assert_df_equality(
        p.claims.select("policy_id"), death_policies, ignore_row_order=True, ignore_nullable=True
    )

    claims = p.claims.join(
        p.policies.select("policy_id", "issue_date", "end_date", "sum_assured"), "policy_id"
    )
    valuation = F.lit(small_cfg.valuation_date)
    assert (
        violations(claims, ~F.col("death_date").between(F.col("issue_date"), F.col("end_date")))
        == 0
    )
    assert violations(claims, F.col("notification_date") <= F.col("death_date")) == 0
    assert violations(claims, F.col("notification_date") > valuation) == 0
    assert violations(claims, F.col("claim_amount") != F.col("sum_assured")) == 0
    paid = F.col("claim_status") == "PAID"
    assert violations(claims, paid != F.col("settlement_date").isNotNull()) == 0
    assert violations(claims, F.col("settlement_date") > valuation) == 0


def test_unreported_deaths_are_not_claims(small_portfolio):
    """Deaths notified after the valuation date exist in the simulation only (IBNR)."""
    sim = small_portfolio.simulation
    unreported = sim.filter(F.col("death_date").isNotNull() & ~F.col("death_reported"))
    assert unreported.join(small_portfolio.claims, "policy_id", "left_semi").count() == 0
    assert violations(unreported, F.col("status") == "DEATH") == 0
