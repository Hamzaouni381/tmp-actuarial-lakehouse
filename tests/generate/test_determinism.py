"""Same seed -> byte-identical files. The SAS reference outputs rely on it."""

import hashlib

import pytest

from tmp_lakehouse.generate.config import GENERATED_FILES, GeneratorConfig
from tmp_lakehouse.generate.run import OutputExistsError, generate_raw_files

CFG = GeneratorConfig(seed=11, n_insured=120)


def _digests(folder):
    return {
        name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in GENERATED_FILES
    }


def test_same_seed_gives_identical_files(spark, fake_mortality, tmp_path):
    generate_raw_files(spark, CFG, fake_mortality, tmp_path / "a")
    generate_raw_files(spark, CFG, fake_mortality, tmp_path / "b")
    assert _digests(tmp_path / "a") == _digests(tmp_path / "b")


def test_other_seed_gives_other_data(spark, fake_mortality, tmp_path):
    generate_raw_files(spark, CFG, fake_mortality, tmp_path / "a")
    other = GeneratorConfig(seed=12, n_insured=CFG.n_insured)
    generate_raw_files(spark, other, fake_mortality, tmp_path / "b")
    a, b = _digests(tmp_path / "a"), _digests(tmp_path / "b")
    assert a["policies.csv"] != b["policies.csv"]


def test_refuses_to_overwrite_without_force(spark, fake_mortality, tmp_path):
    (tmp_path / "policies.csv").write_text("already here\n")
    with pytest.raises(OutputExistsError):
        generate_raw_files(spark, CFG, fake_mortality, tmp_path)
    assert (tmp_path / "policies.csv").read_text() == "already here\n"
