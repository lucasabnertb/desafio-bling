import duckdb

conn = duckdb.connect(
    database="data_lake_storage/serving/analytics.duckdb",
    read_only=True
)

try:

    result = conn.execute("""
        SELECT *
        FROM analytics.api_daily_metrics
        LIMIT 10
    """).fetchdf()

    print(result.to_string(index=False))

finally:

    conn.close()