"""Generator parameters.

Two kinds of values live here:
  * technical settings (seed, volume, dates)
  * SIMULATION ASSUMPTIONS: chosen to make the synthetic portfolio plausible. They are
    NOT actuarial reference figures and must never be presented as such. The only
    reference data is the INSEE life table, downloaded by `generate.mortality`.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

RAW_DIR = Path("data/raw")  # golden raw files (read-only for everyone but the generator)
EXTERNAL_DIR = Path("data/external")  # downloaded source files (INSEE xlsx)

MORTALITY_FILE = "mortality_table.csv"
GENERATED_FILES = (
    "insured.csv",
    "policies.csv",
    "premiums.csv",
    "claims.csv",
    "_defects_manifest.csv",
    "_run_info.json",
)


@dataclass(frozen=True)
class GeneratorConfig:
    # --- Technical settings ---
    seed: int = 42
    n_insured: int = 10_000
    valuation_date: date = date(2025, 12, 31)  # "date d'arrêté" of the extract
    issue_start: date = date(2010, 1, 1)
    issue_end: date = date(2025, 12, 31)

    # --- Product rules (TMP = level term life cover) ---
    min_issue_age: int = 18
    max_issue_age: int = 65
    max_end_age: int = 75  # issue_age + term must not exceed this
    terms: tuple[int, ...] = (5, 10, 15, 20, 25)  # product TMP05 ... TMP25 (sorted)

    # --- SIMULATION ASSUMPTIONS (not reference figures) ---
    female_share: float = 0.5
    smoker_share: float = 0.2
    second_policy_share: float = 0.15  # insured holding a second, later policy
    regions: tuple[str, ...] = (  # metropolitan French regions, equal weights
        "ARA", "BFC", "BRE", "CVL", "COR", "GES", "HDF",
        "IDF", "NOR", "NAQ", "OCC", "PDL", "PAC",
    )  # fmt: skip
    frequency_weights: tuple[tuple[str, float], ...] = (("M", 0.5), ("Q", 0.2), ("A", 0.3))
    sum_assured_median: float = 150_000.0  # log-normal capital
    sum_assured_sigma: float = 0.6
    sum_assured_min: float = 20_000.0
    sum_assured_max: float = 2_000_000.0
    selection_factor: float = 0.6  # insured lives (medical selection) vs general population
    smoker_factor: float = 2.0  # smokers' mortality multiplier
    premium_loading: float = 0.25  # premium = expected cost x (1 + loading)
    annual_lapse_rate: float = 0.05
    unpaid_premium_rate: float = 0.01
    max_payment_delay_days: int = 14
    max_notification_delay_days: int = 180  # death -> insurer notified
    min_settlement_delay_days: int = 10  # notification -> claim paid
    max_settlement_delay_days: int = 90

    # --- Data quality ---
    defect_rate: float = 0.02  # share of rows that receive one injected defect

    @property
    def issue_window_days(self) -> int:
        return (self.issue_end - self.issue_start).days + 1
