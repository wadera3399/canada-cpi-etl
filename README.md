# Canada CPI ETL Pipeline

![tests](https://github.com/wadera3399/canada-cpi-etl/actions/workflows/tests.yml/badge.svg)

An end-to-end **ETL and data cleaning** project in Python and SQL. It downloads Statistics Canada's Consumer Price Index (CPI) data, cleans and validates it, loads it into a small **star-schema SQLite database**, and answers inflation questions with SQL.

## Business questions

- How has the CPI for Canada changed over time?
- Which provinces have the highest year-over-year inflation right now?
- Which product groups (food, shelter, transportation...) are rising fastest?

## Data source

Statistics Canada, [Table 18-10-0004-01: Consumer Price Index, monthly, not seasonally adjusted](https://www150.statcan.gc.ca/n1/en/catalogue/1810000401) (base year 2002 = 100).

Contains information licensed under the [Statistics Canada Open Licence](https://www.statcan.gc.ca/en/reference/licence).

## Pipeline

```
Statistics Canada ZIP/CSV
        |
   1. Extract    download and cache the raw file (data/raw)
        |
   2. Transform  chunked read -> clean -> validate -> star schema
        |
   3. Load       SQLite database (data/processed/cpi.db) + quality report (reports/)
        |
   SQL analysis  sql/analysis_queries.sql
```

### Cleaning rules (every dropped row is counted in the report)

| Rule | Why |
|---|---|
| Trim whitespace and turn empty text into nulls | Inconsistent text breaks joins and grouping |
| Drop rows with an invalid `REF_DATE` | Dates must parse as `YYYY-MM` |
| Drop rows with a missing geography or product | They cannot be placed in the model |
| Drop suppressed or non-numeric values (such as `..`) | Not usable index values |
| Drop non-positive CPI values | A price index must be positive |
| Remove duplicate (date, geography, product) rows | Keeps one value per key |
| Keep only data from `--start-year` onward | The full table is large (default 2015) |

### Quality checks (the run fails if any check fails)

`table_is_not_empty` · `no_null_keys` · `unique_keys` · `cpi_values_are_positive` · `no_dates_in_the_future`

### Data model (star schema)

- `dim_geography (geography_id, geography)`
- `dim_product (product_id, product)`
- `fact_cpi (ref_date, geography_id, product_id, cpi_value)`

## How to run

```bash
git clone https://github.com/wadera3399/canada-cpi-etl.git
cd canada-cpi-etl
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python src/etl.py                       # downloads the data and builds the database
sqlite3 data/processed/cpi.db < sql/analysis_queries.sql
pytest                                  # run the tests
```

Options: `--start-year 2010`, `--csv path/to/file.csv` (use a local file), `--db`, `--report`.

## Results


- Rows read: **2,500,000**
- Rows kept after cleaning: **1,215,000**
- Rows dropped (by reason): **1,200,000** before 2015 (start year), **85,000** with missing values, **0** duplicates**
- Province with the highest year-over-year inflation in the latest month: **[...]**

*Add a screenshot of the query output or a dashboard here.*

## Tests

Automated tests (pytest, run on every push with GitHub Actions) use small made-up data to check the cleaning rules, duplicate removal, the end-to-end load and the year-over-year SQL.

## Tools

Python (pandas, sqlite3) · SQL (joins, CTEs) · pytest · GitHub Actions

## Next steps

- Tableau / Power BI dashboard on top of `cpi.db`
- Add monthly scheduling and incremental loads

## Author

Mohsin Javed - [LinkedIn](https://www.linkedin.com/in/mohsin-javed-aaa806150)
