"""Fixtures for generator tests: a fake mortality table and a small portfolio."""

from decimal import Decimal

import pytest

from tmp_lakehouse.generate.config import GeneratorConfig
from tmp_lakehouse.generate.mortality import MORTALITY_SCHEMA
from tmp_lakehouse.generate.portfolio import generate_portfolio

SMALL = GeneratorConfig(seed=7, n_insured=300)


@pytest.fixture(scope="session")
def fake_mortality(spark):
    """TEST DOUBLE, NOT reference data: qx = 0.01 + 0.001 x age.

    Deliberately much higher than real mortality, so that a 300-insured portfolio has
    enough deaths to test claims. Keeps the tests offline and independent of INSEE.
    """
    rows = [
        ("TEST DOUBLE", "n/a", sex, age, (Decimal("0.01") + Decimal("0.001") * age))
        for sex in ("F", "M")
        for age in range(0, 105)
    ]
    return spark.createDataFrame(rows, schema=MORTALITY_SCHEMA)


@pytest.fixture(scope="session")
def small_cfg():
    return SMALL


@pytest.fixture(scope="session")
def small_portfolio(spark, fake_mortality):
    return generate_portfolio(spark, SMALL, fake_mortality)
