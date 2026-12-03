"""Pipeline settings: business constants of the legacy SAS chain + where the data lives.

Mirrors sas_legacy/programs/00_setup.sas (%let val_date, first_year, last_year).
Kept separate from generate/config.py on purpose: in real life the pipeline knows
nothing about how its input files were produced.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    valuation_date: date = date(2025, 12, 31)  # "date d'arrêté" (SAS &val_date)
    first_year: int = 2010  # first calendar year of exposure (SAS &first_year)
    last_year: int = 2025  # last calendar year of exposure (SAS &last_year)
    raw_dir: Path = Path("data/raw")  # input CSV files (read-only)
    lakehouse_dir: Path = Path("data/lakehouse")  # Delta tables: <layer>/<table>
    sas_outputs_dir: Path = Path("sas_legacy/outputs")  # SAS reference results (read-only)
    # None = local Delta directories under lakehouse_dir; set (e.g. "workspace") = Unity
    # Catalog tables <catalog>.<layer>.<table> on Databricks
    catalog: str | None = None

    @property
    def years(self) -> list[int]:
        """Calendar years first_year..last_year, both included."""
        return list(range(self.first_year, self.last_year + 1))
