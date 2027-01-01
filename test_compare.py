from dataslip import CsvEndpoint, NdjsonEndpoint, ParquetEndpoint, SqliteEndpoint, TransferConfig

# 1. Parquet -> CSV (live progress spinner enabled by default)
TransferConfig(
    source=ParquetEndpoint("./out/sample_1m.parquet"),
    target=CsvEndpoint("./out/sample_1m.csv"),
    auto=True,
).run()

# 2. Parquet -> NDJSON
TransferConfig(
    source=ParquetEndpoint("./out/sample_1m.parquet"),
    target=NdjsonEndpoint("./out/sample_1m.ndjson"),
    auto=True,
).run()

# 3. Parquet -> SQLite with rename + cast
TransferConfig(
    source=ParquetEndpoint("./out/sample_1m.parquet"),
    target=SqliteEndpoint("./out/sample_1m.db", "records"),
    rename={"old_col": "new_col"},
    cast={"amount": "float64"},
    auto=True,
).run()

# 4. Subset / fast dry-run check
TransferConfig(
    source=ParquetEndpoint("./out/sample_1m.parquet", include_columns=("col1", "col2")),
    target=CsvEndpoint("./out/sample_subset.csv"),
    limit=10_000,
    dry_run=True,
).run()