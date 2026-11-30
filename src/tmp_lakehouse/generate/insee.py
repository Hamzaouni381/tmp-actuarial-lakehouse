"""Download and parse the official INSEE life table (standard library only, no Spark).

Source: INSEE, "DEC6 - Table de mortalité en données triennales, France",
publication of 15/06/2026: https://www.insee.fr/fr/statistiques/8999019
We use the sheet "2025" = years 2023 to 2025 (provisional result): the most recent
period, and the first one that no longer contains the Covid excess-mortality years
2020-2022.

No number is typed by hand: the file is downloaded, its SHA-256 fingerprint is
checked against the value pinned below, then the quotients are read from the cells.
If INSEE replaces the file, the fingerprint changes and we stop instead of silently
using different reference data.
"""

import hashlib
import urllib.request
from decimal import Decimal
from pathlib import Path

from tmp_lakehouse.generate.xlsx import read_sheet

DEC6_URL = (
    "https://www.insee.fr/fr/statistiques/fichier/8999019/6_FR_Table_mortalite_triennale.xlsx"
)
DEC6_SHA256 = "74c0cf656dca08d51e42117f11bda71e9edcec7249e17a8a183caab89f5e0af4"
DEC6_SHEET = "2025"
SOURCE = "INSEE DEC6"
PERIOD = "2023-2025"

# Sheet layout (checked in parse_dec6): ages in column A from row 6;
# women's quotient in column F, men's in column I, both per 100 000 survivors.
_FIRST_ROW = 6
_QX_COLUMNS = {"F": "F", "M": "I"}
_PER = Decimal(100_000)
_QX_STEP = Decimal("0.00001")


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_dec6(dest: Path) -> Path:
    """Download the INSEE file to dest (skipped if a verified copy is already there)."""
    if dest.exists() and sha256_of(dest) == DEC6_SHA256:
        print(f"Using cached {dest}")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    request = urllib.request.Request(DEC6_URL, headers={"User-Agent": "tmp-lakehouse/0.1"})
    print(f"Downloading {DEC6_URL}")
    with urllib.request.urlopen(request, timeout=60) as response:
        dest.write_bytes(response.read())
    actual = sha256_of(dest)
    if actual != DEC6_SHA256:
        raise ValueError(
            f"SHA-256 mismatch for {dest}: expected {DEC6_SHA256}, got {actual}. "
            "INSEE changed the file: review it before updating the pinned fingerprint."
        )
    return dest


def parse_dec6(path: Path) -> list[tuple[str, str, str, int, Decimal]]:
    """Return rows (source, period, sex, age, qx) with qx as an exact Decimal in [0, 1]."""
    cells = read_sheet(path, DEC6_SHEET)

    # Guard rails: fail loudly if the layout is not the one we coded against
    title = cells.get("A1", "")
    if "DEC6" not in title or "2023" not in title or "2025" not in title:
        raise ValueError(f"unexpected sheet title: {title!r}")
    if cells.get("E4", "").strip() != "Femmes" or cells.get("H4", "").strip() != "Hommes":
        raise ValueError("unexpected column groups (expected Femmes in E, Hommes in H)")
    for col in _QX_COLUMNS.values():
        if not cells.get(f"{col}5", "").startswith("Quotient"):
            raise ValueError(f"column {col} is not a mortality quotient")

    rows: list[tuple[str, str, str, int, Decimal]] = []
    row = _FIRST_ROW
    while (age_text := cells.get(f"A{row}", "").strip()).isdigit():
        age = int(age_text)
        if age != row - _FIRST_ROW:
            raise ValueError(f"non-contiguous age {age} at row {row}")
        for sex, col in _QX_COLUMNS.items():
            per_100k = Decimal(cells[f"{col}{row}"])
            if per_100k != per_100k.to_integral_value():
                raise ValueError(f"{col}{row}: expected an integer per 100 000, got {per_100k}")
            qx = (per_100k / _PER).quantize(_QX_STEP)
            if not Decimal(0) <= qx <= Decimal(1):
                raise ValueError(f"{col}{row}: qx {qx} outside [0, 1]")
            rows.append((SOURCE, PERIOD, sex, age, qx))
        row += 1

    if row == _FIRST_ROW:
        raise ValueError("no age rows found")
    return rows
