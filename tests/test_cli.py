"""Job entry point: argument parsing and config overrides (the steps themselves are tested
in their own layers)."""

from pathlib import Path

import pytest

from tmp_lakehouse.cli import config_from, parse_args
from tmp_lakehouse.common.config import PipelineConfig


def test_defaults_are_the_local_config():
    assert config_from(parse_args(["gold"])) == PipelineConfig()


def test_databricks_options_override_the_defaults():
    args = parse_args(
        [
            "bronze",
            "--catalog",
            "workspace",
            "--raw-dir",
            "/Volumes/workspace/landing/files/raw",
            "--table",
            "insured",
            "--table",
            "claims",
        ]
    )
    cfg = config_from(args)
    assert cfg.catalog == "workspace"
    assert cfg.raw_dir == Path("/Volumes/workspace/landing/files/raw")
    assert cfg.sas_outputs_dir == PipelineConfig().sas_outputs_dir  # not given: default
    assert args.table == ["insured", "claims"]


def test_unknown_step_is_refused():
    with pytest.raises(SystemExit):
        parse_args(["platinum"])


def test_unknown_bronze_table_is_refused(spark, tmp_path):
    from tmp_lakehouse.bronze.ingest import run_bronze

    with pytest.raises(ValueError, match="unknown raw tables"):
        run_bronze(spark, PipelineConfig(lakehouse_dir=tmp_path), ["nope"])
