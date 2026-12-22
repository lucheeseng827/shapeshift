-- The orders file to Parquet with DuckDB (track 05.1): its JSON reader infers the columns.
COPY (SELECT * FROM read_json_auto('orders-100k.jsonl')) TO 'duckdb.parquet' (FORMAT parquet);
