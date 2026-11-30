"""Mortality table: xlsx reader, INSEE parser, and the downloaded CSV (if present)."""

import zipfile
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from tmp_lakehouse.generate.config import MORTALITY_FILE
from tmp_lakehouse.generate.insee import parse_dec6
from tmp_lakehouse.generate.mortality import read_mortality
from tmp_lakehouse.generate.xlsx import read_sheet

REPO = Path(__file__).resolve().parents[2]
DOWNLOADED = REPO / "data" / "raw" / MORTALITY_FILE

# Strict Open XML namespaces, as used by INSEE
MAIN = "http://purl.oclc.org/ooxml/spreadsheetml/main"
REL = "http://purl.oclc.org/ooxml/officeDocument/relationships"
PKG = "http://schemas.openxmlformats.org/package/2006/relationships"


def make_xlsx(path: Path, sheet: str, cells: dict[str, str | int]) -> Path:
    """Build a tiny Strict-OOXML workbook: strings go to sharedStrings, ints stay numbers."""
    strings = [v for v in cells.values() if isinstance(v, str)]
    xml_cells = []
    for ref, value in cells.items():
        if isinstance(value, str):
            xml_cells.append(f'<c r="{ref}" t="s"><v>{strings.index(value)}</v></c>')
        else:
            xml_cells.append(f'<c r="{ref}"><v>{value}</v></c>')
    sst = "".join(f"<si><t>{s}</t></si>" for s in strings)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(
            "xl/workbook.xml",
            f'<workbook xmlns="{MAIN}" xmlns:r="{REL}"><sheets>'
            f'<sheet name="{sheet}" sheetId="1" r:id="rId1"/></sheets></workbook>',
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            f'<Relationships xmlns="{PKG}">'
            f'<Relationship Id="rId1" Type="{REL}/worksheet" Target="worksheets/sheet1.xml"/>'
            "</Relationships>",
        )
        zf.writestr("xl/sharedStrings.xml", f'<sst xmlns="{MAIN}">{sst}</sst>')
        zf.writestr(
            "xl/worksheets/sheet1.xml",
            f'<worksheet xmlns="{MAIN}"><sheetData><row>{"".join(xml_cells)}</row>'
            "</sheetData></worksheet>",
        )
    return path


def dec6_like(path: Path, title: str = "DEC6 - Table ... Années de 2023 à 2025") -> Path:
    """Same layout as the INSEE sheet, with 3 made-up ages (parser test input only)."""
    cells: dict[str, str | int] = {
        "A1": title,
        "E4": "Femmes",
        "H4": "Hommes",
        "F5": "Quotient de mortalité",
        "I5": "Quotient de mortalité",
    }
    for age, (women, men) in enumerate([(380, 449), (27, 29), (17, 22)]):
        row = 6 + age
        cells.update({f"A{row}": age, f"F{row}": women, f"I{row}": men})
    return make_xlsx(path, "2025", cells)


def test_xlsx_reader_reads_strict_ooxml(tmp_path):
    path = make_xlsx(tmp_path / "t.xlsx", "S", {"A1": "hello", "B1": 415})
    assert read_sheet(path, "S") == {"A1": "hello", "B1": "415"}
    with pytest.raises(KeyError):
        read_sheet(path, "missing")


def test_parse_dec6_converts_per_100k_to_exact_qx(tmp_path):
    rows = parse_dec6(dec6_like(tmp_path / "d.xlsx"))
    assert len(rows) == 6
    assert ("INSEE DEC6", "2023-2025", "F", 0, Decimal("0.00380")) in rows
    assert ("INSEE DEC6", "2023-2025", "M", 2, Decimal("0.00022")) in rows


def test_parse_dec6_rejects_an_unexpected_layout(tmp_path):
    with pytest.raises(ValueError, match="title"):
        parse_dec6(dec6_like(tmp_path / "d.xlsx", title="DEC6 - Années de 2017 à 2019"))


@pytest.mark.skipif(
    not DOWNLOADED.exists(), reason="run python -m tmp_lakehouse.generate.mortality"
)
def test_downloaded_mortality_table(spark):
    df = read_mortality(spark, DOWNLOADED)
    assert df.count() == 2 * 105  # 2 sexes x ages 0..104
    per_sex = df.groupBy("sex").agg(
        F.min("age").alias("lo"), F.max("age").alias("hi"), F.count("*").alias("n")
    )
    for r in per_sex.collect():
        assert r.sex in ("F", "M")
        assert (r.lo, r.hi, r.n) == (0, 104, 105)  # contiguous ages
    assert df.filter(~F.col("qx").between(0, 1)).count() == 0
    assert df.filter(F.col("source") != "INSEE DEC6").count() == 0
