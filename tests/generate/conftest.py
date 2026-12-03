"""Fixtures for generator tests. fake_mortality and small_cfg live in tests/conftest.py."""

import pytest

from tmp_lakehouse.generate.portfolio import generate_portfolio


@pytest.fixture(scope="session")
def small_portfolio(spark, small_cfg, fake_mortality):
    return generate_portfolio(spark, small_cfg, fake_mortality)
