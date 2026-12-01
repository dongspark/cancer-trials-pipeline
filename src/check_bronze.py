import duckdb

print(duckdb.sql("""
    SELECT COUNT(*)               AS n_rows,
           COUNT(DISTINCT nct_id) AS n_ids,
           COUNT(DISTINCT _load_id) AS n_loads,
           MIN(_extracted_at)     AS extracted_at,
           MIN(_source)           AS source
    FROM 'data/bronze/studies/*/*.parquet'
"""))

print(duckdb.sql("""
    SELECT overall_status, COUNT(*) AS n
    FROM 'data/bronze/studies/*/*.parquet'
    GROUP BY 1 ORDER BY 2 DESC
"""))