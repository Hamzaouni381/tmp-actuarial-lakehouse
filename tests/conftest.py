"""Shared pytest fixtures. pytest loads this file automatically."""

from decimal import Decimal

import pytest

from tmp_lakehouse.common.schemas import MORTALITY_SCHEMA
from tmp_lakehouse.common.spark import get_spark
from tmp_lakehouse.generate.config import GeneratorConfig


@pytest.fixture(scope="session")
def spark():
    """One local SparkSession (with Delta) shared by ALL tests.

    scope="session": starting the JVM takes ~30 s, so we do it once, not per test.
    """
    session = get_spark("tmp-lakehouse-tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def small_cfg():
    """A 300-insured portfolio: big enough to contain every defect type, fast to process."""
    return GeneratorConfig(seed=7, n_insured=300)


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
