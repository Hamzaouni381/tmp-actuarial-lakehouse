"""Minimal .xlsx cell reader built on the standard library only.

Why not openpyxl? INSEE publishes its files in "Strict Open XML" (namespace
purl.oclc.org), a variant openpyxl cannot read (it silently sees zero sheets).
An .xlsx file is just a zip of XML files, so reading cell values is simple:

  xl/workbook.xml             -> sheet names and their relationship ids
  xl/_rels/workbook.xml.rels  -> relationship id -> worksheet file
  xl/sharedStrings.xml        -> text values, referenced by index from cells
  xl/worksheets/sheetN.xml    -> the cells: <c r="B6" t="s"><v>12</v></c>

Matching tags by local name makes the reader work for Strict and Transitional files.
"""

import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path


def _local(tag: str) -> str:
    """'{namespace}row' -> 'row'."""
    return tag.rsplit("}", 1)[-1]


def _children(elem: ET.Element, name: str) -> list[ET.Element]:
    return [child for child in elem if _local(child.tag) == name]


def _text(elem: ET.Element) -> str:
    """Concatenate every <t> text node below elem (rich text has several)."""
    return "".join(node.text or "" for node in elem.iter() if _local(node.tag) == "t")


def sheet_names(path: Path) -> list[str]:
    with zipfile.ZipFile(path) as zf:
        workbook = ET.fromstring(zf.read("xl/workbook.xml"))
    return [e.get("name", "") for e in workbook.iter() if _local(e.tag) == "sheet"]


def read_sheet(path: Path, sheet: str) -> dict[str, str]:
    """Return {cell reference: text value} for one sheet, e.g. {"A6": "0", "F6": "380"}.

    Numbers are returned as their exact text in the file (no float conversion),
    so the caller decides how to parse them (we use Decimal: no rounding error).
    """
    with zipfile.ZipFile(path) as zf:
        workbook = ET.fromstring(zf.read("xl/workbook.xml"))
        rels = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
        targets = {r.get("Id"): r.get("Target", "") for r in rels}

        rel_id = None
        for elem in workbook.iter():
            if _local(elem.tag) == "sheet" and elem.get("name") == sheet:
                # The r:id attribute is namespaced: match it by local name too
                rel_id = next(v for k, v in elem.attrib.items() if _local(k) == "id")
        if rel_id is None:
            raise KeyError(f"sheet {sheet!r} not found in {path}")

        target = targets[rel_id].lstrip("/")
        member = target if target.startswith("xl/") else f"xl/{target}"

        shared: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            sst = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            shared = [_text(si) for si in _children(sst, "si")]

        root = ET.fromstring(zf.read(member))

    cells: dict[str, str] = {}
    for cell in root.iter():
        if _local(cell.tag) != "c":
            continue
        ref, kind = cell.get("r", ""), cell.get("t")
        if kind == "inlineStr":
            cells[ref] = _text(cell)
            continue
        values = _children(cell, "v")
        if not values or values[0].text is None:
            continue
        raw = values[0].text
        cells[ref] = shared[int(raw)] if kind == "s" else raw
    return cells
