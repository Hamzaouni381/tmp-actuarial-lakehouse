"""Shared pytest fixtures. pytest loads this file automatically."""

import pytest

from tmp_lakehouse.common.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    """One local SparkSession (with Delta) shared by ALL tests.

    scope="session": starting the JVM takes ~30 s, so we do it once, not per test.
    """
    session = get_spark("tmp-lakehouse-tests")
    yield session
    session.stop()
