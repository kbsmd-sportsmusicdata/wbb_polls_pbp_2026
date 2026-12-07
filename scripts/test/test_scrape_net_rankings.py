"""Tests for scrape_net_rankings.py: (AQ) parsing and the .xlsx manual loader.

Run: pytest scripts/test/test_scrape_net_rankings.py
"""
import sys
import zipfile
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import scrape_net_rankings as snr  # noqa: E402


def test_parse_aq_only_strips_aq():
    df = pd.DataFrame({"team": [
        "UConn (AQ)", "Miami (OH)", "St. John's (NY)", "Saint Mary's (CA)", "Texas",
    ]})
    out = snr.parse_aq_fields(df)
    assert out["team"].tolist() == [
        "UConn", "Miami (OH)", "St. John's (NY)", "Saint Mary's (CA)", "Texas",
    ]
    assert out["automatic_qualifier"].tolist() == ["AQ", "Non", "Non", "Non", "Non"]
    assert out["conference_winner"].tolist() == [1, 0, 0, 0, 0]


def test_parse_aq_school_with_state_and_aq():
    out = snr.parse_aq_fields(pd.DataFrame({"team": ["Miami (OH) (AQ)"]}))
    assert out["team"].tolist() == ["Miami (OH)"]
    assert out["conference_winner"].tolist() == [1]


def _write_xlsx(path, rows):
    """Minimal xlsx with inline strings and NO styles.xml -- the reader must not
    depend on openpyxl-style parsing."""
    def cell(ref, v):
        return f'<c r="{ref}" t="inlineStr"><is><t>{v}</t></is></c>'
    body = ""
    for i, row in enumerate(rows, start=1):
        cells = "".join(cell(f"{chr(65 + j)}{i}", v) for j, v in enumerate(row) if v != "")
        body += f'<row r="{i}">{cells}</row>'
    sheet = ('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
             f"<sheetData>{body}</sheetData></worksheet>")
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("xl/worksheets/sheet1.xml", sheet)


ROWS = [
    ["Team", "Conference", "NET Rank", "PrevNET", "DivIWL"],
    ["South Carolina", "SEC", "1", "", "11-0"],
    ["Miami (OH)", "MAC", "55", "", "9-2"],
]


def test_read_xlsx_keeps_strings_and_blanks(tmp_path):
    f = tmp_path / "x.xlsx"
    _write_xlsx(f, ROWS)
    df = snr.read_xlsx(f)
    assert df.columns.tolist() == ROWS[0]
    assert df["DivIWL"].tolist() == ["11-0", "9-2"]  # W-L strings survive
    assert pd.isna(df["PrevNET"]).all()


def test_load_manual_export_xlsx_adds_date_from_filename(tmp_path):
    f = tmp_path / "net_rankings_manual_20261206.xlsx"
    _write_xlsx(f, ROWS)
    df = snr.load_manual_export(f)
    assert df["date"].unique().tolist() == ["2026-12-06"]
    assert {"net_rank", "team"} <= set(df.columns)


def test_load_manual_export_xlsx_saved_as_csv(tmp_path):
    f = tmp_path / "net_rankings_manual_20261206.csv"
    _write_xlsx(f, ROWS)  # xlsx content, .csv extension
    df = snr.load_manual_export(f)
    assert len(df) == 2 and df["team"].tolist() == ["South Carolina", "Miami (OH)"]


def test_load_manual_export_plain_csv_unchanged(tmp_path):
    f = tmp_path / "net_rankings_manual_20261206.csv"
    f.write_text("Team,Conference,NET Rank\nUConn,Big East,1\n")
    df = snr.load_manual_export(f)
    assert df["team"].tolist() == ["UConn"]


def test_manual_export_already_loaded(tmp_path, monkeypatch):
    monkeypatch.setattr(snr, "DATA_DIR", tmp_path)
    export = tmp_path / "net_rankings_manual_20261206.xlsx"
    export.write_bytes(b"x")
    # No master yet -> not loaded
    assert snr.manual_export_already_loaded(export) is False
    (tmp_path / "net_rankings_master.csv").write_text(
        "date,team,net_rank\n2026-12-06,UConn,1\n")
    assert snr.manual_export_already_loaded(export) is True
    newer = tmp_path / "net_rankings_manual_20261213.xlsx"
    newer.write_bytes(b"x")
    assert snr.manual_export_already_loaded(newer) is False


def test_manual_export_already_loaded_handles_slash_dates(tmp_path, monkeypatch):
    monkeypatch.setattr(snr, "DATA_DIR", tmp_path)
    (tmp_path / "net_rankings_master.csv").write_text(
        "Date,team,net_rank\n2026/04/05,UConn,1\n")
    export = tmp_path / "net_rankings_manual_20260405.csv"
    export.write_text("x")
    assert snr.manual_export_already_loaded(export) is True
