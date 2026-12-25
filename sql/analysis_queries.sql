-- Analysis queries for the CPI database (SQLite).
-- Run with:  sqlite3 data/processed/cpi.db < sql/analysis_queries.sql

-- 1. Canada all-items CPI, most recent 24 months
SELECT f.ref_date, f.cpi_value
FROM fact_cpi f
JOIN dim_geography g ON g.geography_id = f.geography_id
JOIN dim_product   p ON p.product_id   = f.product_id
WHERE g.geography = 'Canada' AND p.product = 'All-items'
ORDER BY f.ref_date DESC
LIMIT 24;

-- 2. Year-over-year inflation by province in the latest month (all-items)
WITH latest AS (SELECT MAX(ref_date) AS ref_date FROM fact_cpi)
SELECT g.geography,
       cur.ref_date,
       cur.cpi_value  AS cpi_now,
       prev.cpi_value AS cpi_year_ago,
       ROUND((cur.cpi_value / prev.cpi_value - 1) * 100, 1) AS yoy_inflation_pct
FROM fact_cpi cur
JOIN latest l        ON cur.ref_date = l.ref_date
JOIN fact_cpi prev   ON prev.geography_id = cur.geography_id
                    AND prev.product_id   = cur.product_id
                    AND prev.ref_date     = date(cur.ref_date, '-12 months')
JOIN dim_geography g ON g.geography_id = cur.geography_id
JOIN dim_product   p ON p.product_id   = cur.product_id
WHERE p.product = 'All-items'
  AND g.geography IN ('Newfoundland and Labrador', 'Prince Edward Island',
                      'Nova Scotia', 'New Brunswick', 'Quebec', 'Ontario',
                      'Manitoba', 'Saskatchewan', 'Alberta', 'British Columbia')
ORDER BY yoy_inflation_pct DESC;

-- 3. Which product groups rose fastest over the last 12 months in Canada?
WITH latest AS (SELECT MAX(ref_date) AS ref_date FROM fact_cpi)
SELECT p.product,
       ROUND((cur.cpi_value / prev.cpi_value - 1) * 100, 1) AS yoy_pct
FROM fact_cpi cur
JOIN latest l        ON cur.ref_date = l.ref_date
JOIN fact_cpi prev   ON prev.geography_id = cur.geography_id
                    AND prev.product_id   = cur.product_id
                    AND prev.ref_date     = date(cur.ref_date, '-12 months')
JOIN dim_geography g ON g.geography_id = cur.geography_id
JOIN dim_product   p ON p.product_id   = cur.product_id
WHERE g.geography = 'Canada'
ORDER BY yoy_pct DESC
LIMIT 10;
