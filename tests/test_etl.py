"""Tests use small, made-up data that imitates the layout of the StatCan file."""
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import etl  # noqa: E402

PRODUCT_COL = "Products and product groups"


def raw_frame(rows):
    return pd.DataFrame(rows, columns=["REF_DATE", "GEO", PRODUCT_COL, "VALUE"])


def test_clean_chunk_drops_and_counts_bad_rows():
    raw = raw_frame(
        [
            ["2024-01", " Canada ", "All-items", "157.0"],   # good (needs trimming)
            ["2024-02", "Canada", "All-items", ".."],         # suppressed value
            ["not-a-date", "Canada", "All-items", "158.0"],   # bad date
            ["2024-03", "", "All-items", "159.0"],            # missing geography
            ["2024-04", "Canada", "All-items", "-5"],         # impossible value
            ["2010-01", "Canada", "All-items", "120.0"],      # before start year
        ]
    )
    df, stats = etl.clean_chunk(raw, start_year=2015)

    assert len(df) == 1
    assert df.iloc[0]["geography"] == "Canada"  # whitespace removed
    assert stats["dropped_missing_value"] == 1
    assert stats["dropped_invalid_date"] == 1
    assert stats["dropped_missing_key"] == 1
    assert stats["dropped_non_positive_value"] == 1
    assert stats["filtered_before_start_year"] == 1


def test_transform_removes_duplicates(tmp_path):
    csv = tmp_path / "raw.csv"
    raw_frame(
        [
            ["2024-01", "Canada", "All-items", "157.0"],
            ["2024-01", "Canada", "All-items", "157.0"],  # duplicate
            ["2024-02", "Canada", "All-items", "158.0"],
        ]
    ).assign(DGUID="x", UOM="Index").to_csv(csv, index=False)

    df, stats = etl.transform(csv, start_year=2015)
    assert len(df) == 2
    assert stats["dropped_duplicates"] == 1
    assert all(c["passed"] for c in etl.run_quality_checks(df))


def test_transform_raises_when_nothing_is_valid(tmp_path):
    csv = tmp_path / "raw.csv"
    raw_frame([["bad", "Canada", "All-items", "1"]]).to_csv(csv, index=False)
    with pytest.raises(ValueError):
        etl.transform(csv, start_year=2015)


def test_end_to_end_and_yoy_query(tmp_path):
    csv, db, report = tmp_path / "raw.csv", tmp_path / "cpi.db", tmp_path / "report.json"

    rows = [
        ["2023-12", "Ontario", "All-items", "100.0"],
        ["2024-12", "Ontario", "All-items", "103.0"],
        ["2023-12", "Canada", "All-items", "100.0"],
        ["2024-12", "Canada", "All-items", "102.0"],
    ]
    raw_frame(rows).to_csv(csv, index=False)

    code = etl.main(["--csv", str(csv), "--db", str(db), "--report", str(report),
                     "--start-year", "2020"])
    assert code == 0
    assert report.exists()

    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM fact_cpi").fetchone()[0] == 4

    # Run the real analysis file: all statements must execute without error.
    sql = (ROOT / "sql" / "analysis_queries.sql").read_text()
    for statement in [s for s in sql.split(";") if s.strip()]:
        conn.execute(statement).fetchall()

    # The province query should report Ontario inflation of 3.0 %.
    yoy = conn.execute(
        """
        WITH latest AS (SELECT MAX(ref_date) AS ref_date FROM fact_cpi)
        SELECT ROUND((cur.cpi_value / prev.cpi_value - 1) * 100, 1)
        FROM fact_cpi cur
        JOIN latest l ON cur.ref_date = l.ref_date
        JOIN fact_cpi prev ON prev.geography_id = cur.geography_id
         AND prev.product_id = cur.product_id
         AND prev.ref_date = date(cur.ref_date, '-12 months')
        JOIN dim_geography g ON g.geography_id = cur.geography_id
        WHERE g.geography = 'Ontario'
        """
    ).fetchone()[0]
    assert yoy == 3.0
