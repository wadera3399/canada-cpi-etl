"""Canada CPI ETL pipeline.

Extract   - download Statistics Canada table 18-10-0004-01
            (Consumer Price Index, monthly, not seasonally adjusted).
Transform - clean the raw file, drop invalid rows (and count why), validate it
            and reshape it into a small star schema.
Load      - write the tables to SQLite and save a data quality report.

Usage:
    python src/etl.py                      # download and run the full pipeline
    python src/etl.py --start-year 2010    # keep more history
    python src/etl.py --csv my_file.csv    # use a local file (no download)
"""
from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import zipfile
from collections import Counter
from contextlib import closing
from pathlib import Path
from urllib.request import Request, urlopen

import pandas as pd

TABLE_ID = "18100004"
DOWNLOAD_URL = f"https://www150.statcan.gc.ca/n1/tbl/csv/{TABLE_ID}-eng.zip"

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
DEFAULT_DB = ROOT / "data" / "processed" / "cpi.db"
DEFAULT_REPORT = ROOT / "reports" / "quality_report.json"

KEY_COLUMNS = ["ref_date", "geography", "product"]

log = logging.getLogger("cpi_etl")


# --------------------------------------------------------------------------- #
# Extract
# --------------------------------------------------------------------------- #
def extract(csv_path: str | Path | None = None) -> Path:
    """Return the path of the raw CSV, downloading it first if needed."""
    if csv_path:
        return Path(csv_path)

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    target = RAW_DIR / f"{TABLE_ID}.csv"
    if target.exists():
        log.info("Using cached file %s", target)
        return target

    zip_path = RAW_DIR / f"{TABLE_ID}-eng.zip"
    log.info("Downloading %s", DOWNLOAD_URL)
    request = Request(DOWNLOAD_URL, headers={"User-Agent": "canada-cpi-etl"})
    with urlopen(request, timeout=120) as response, open(zip_path, "wb") as out:
        while chunk := response.read(1024 * 1024):
            out.write(chunk)

    with zipfile.ZipFile(zip_path) as archive:
        archive.extract(f"{TABLE_ID}.csv", RAW_DIR)
    log.info("Saved %s", target)
    return target


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #
def clean_chunk(raw: pd.DataFrame, start_year: int) -> tuple[pd.DataFrame, Counter]:
    """Clean one chunk of the raw file and count every row that gets dropped."""
    stats: Counter = Counter(rows_in=len(raw))

    df = raw.rename(columns=lambda c: c.strip())
    product_col = next(c for c in df.columns if c.lower().startswith("products"))
    df = df.rename(
        columns={
            "REF_DATE": "ref_date",
            "GEO": "geography",
            "VALUE": "cpi_value",
            product_col: "product",
        }
    )[["ref_date", "geography", "product", "cpi_value"]].copy()

    # Standardise text: trim spaces and turn empty strings into real nulls.
    for col in ("geography", "product"):
        df[col] = df[col].astype("string").str.strip().replace("", pd.NA)

    # Parse types. Anything that cannot be parsed becomes null and is counted below.
    df["ref_date"] = pd.to_datetime(
        df["ref_date"].astype("string").str.strip(), format="%Y-%m", errors="coerce"
    )
    df["cpi_value"] = pd.to_numeric(df["cpi_value"], errors="coerce")

    def drop(mask: pd.Series, reason: str) -> None:
        nonlocal df
        stats[reason] += int(mask.sum())
        df = df[~mask]

    drop(df["ref_date"].isna(), "dropped_invalid_date")
    drop(df["geography"].isna() | df["product"].isna(), "dropped_missing_key")
    drop(df["ref_date"].dt.year < start_year, "filtered_before_start_year")
    drop(df["cpi_value"].isna(), "dropped_missing_value")
    drop(df["cpi_value"] <= 0, "dropped_non_positive_value")

    return df, stats


def transform(
    csv_path: Path, start_year: int, chunksize: int = 250_000
) -> tuple[pd.DataFrame, Counter]:
    """Read the raw CSV in chunks (the full table is large) and clean it."""
    frames: list[pd.DataFrame] = []
    stats: Counter = Counter()

    reader = pd.read_csv(
        csv_path,
        dtype=str,
        encoding="utf-8-sig",
        chunksize=chunksize,
        usecols=lambda c: c.strip() in {"REF_DATE", "GEO", "VALUE"}
        or c.strip().lower().startswith("products"),
    )
    for chunk in reader:
        cleaned, chunk_stats = clean_chunk(chunk, start_year)
        frames.append(cleaned)
        stats.update(chunk_stats)

    if not frames or sum(len(f) for f in frames) == 0:
        raise ValueError("No valid rows left after cleaning - check the input file.")

    df = pd.concat(frames, ignore_index=True)
    before = len(df)
    df = df.drop_duplicates(subset=KEY_COLUMNS, keep="last")
    stats["dropped_duplicates"] = before - len(df)
    stats["rows_out"] = len(df)
    return df.reset_index(drop=True), stats


def run_quality_checks(df: pd.DataFrame) -> list[dict]:
    """Validate the cleaned data. Each check is reported as passed / failed."""
    checks = {
        "table_is_not_empty": len(df) > 0,
        "no_null_keys": bool(df[KEY_COLUMNS].notna().all().all()),
        "unique_keys": not df.duplicated(KEY_COLUMNS).any(),
        "cpi_values_are_positive": bool((df["cpi_value"] > 0).all()),
        "no_dates_in_the_future": bool(df["ref_date"].max() <= pd.Timestamp.today()),
    }
    return [{"check": name, "passed": bool(ok)} for name, ok in checks.items()]


def build_star_schema(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Split the clean table into two dimension tables and one fact table."""
    dim_geography = pd.DataFrame({"geography": sorted(df["geography"].unique())})
    dim_geography.insert(0, "geography_id", range(1, len(dim_geography) + 1))

    dim_product = pd.DataFrame({"product": sorted(df["product"].unique())})
    dim_product.insert(0, "product_id", range(1, len(dim_product) + 1))

    fact = df.merge(dim_geography, on="geography").merge(dim_product, on="product")
    fact["ref_date"] = fact["ref_date"].dt.strftime("%Y-%m-%d")
    fact = fact[["ref_date", "geography_id", "product_id", "cpi_value"]]
    return dim_geography, dim_product, fact


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def load(dim_geography, dim_product, fact, db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as conn:
        dim_geography.to_sql("dim_geography", conn, if_exists="replace", index=False)
        dim_product.to_sql("dim_product", conn, if_exists="replace", index=False)
        fact.to_sql("fact_cpi", conn, if_exists="replace", index=False)
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS ux_fact_cpi "
            "ON fact_cpi (ref_date, geography_id, product_id)"
        )
        conn.commit()
    log.info("Loaded %d fact rows into %s", len(fact), db_path)


def write_report(stats: Counter, checks: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    report = {"row_counts": dict(stats), "quality_checks": checks}
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    log.info("Quality report written to %s", path)


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Canada CPI ETL pipeline")
    parser.add_argument("--start-year", type=int, default=2015)
    parser.add_argument("--csv", help="use a local CSV instead of downloading")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    csv_path = extract(args.csv)
    df, stats = transform(csv_path, args.start_year)

    checks = run_quality_checks(df)
    write_report(stats, checks, args.report)
    failed = [c["check"] for c in checks if not c["passed"]]
    if failed:
        log.error("Quality checks failed: %s", failed)
        return 1

    load(*build_star_schema(df), db_path=args.db)
    log.info("Done. Row counts: %s", dict(stats))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
