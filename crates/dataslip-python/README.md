# dataslip

Python bindings for **dataslip** — a standalone, memory-bounded Rust data movement and comparison engine built on Apache Arrow.

- **In-process native extension** (PyO3 + shared Tokio runtime, GIL released during I/O)
- **Zero YAML required** — configure via URI/path shorthand, helper functions, or typed dataclasses
- **Fully typed** (`.pyi` stubs + PEP 561 `py.typed`)

## Supported Connectors
- `sqlite` (local SQLite database)
- `parquet` (local Apache Parquet: `zstd`, `snappy`, `none`)
- `csv` (local CSV)
- `ndjson` / `json` (local newline-delimited JSON)
- `postgres` (PostgreSQL via `uri_env` environment variable)

## Quick Start

### 1. URI / Path Shorthand
```python
import dataslip

dataslip.transfer("./data/orders.csv", "./out/orders.parquet?compression=snappy")
dataslip.transfer("sqlite:///./data/src.db#orders", "env://MY_PG_URL#public.orders", mode="upsert")
```

### 2. Helper Functions
```python
import dataslip

dataslip.transfer(
    source=dataslip.sqlite("./data/src.db", "orders", include_columns=["id", "amount"]),
    target=dataslip.parquet("./out/orders.parquet", compression="zstd"),
    mode="truncate_load",
    max_arrow_memory_mb=128,
)
```

### 3. Typed Dataclass Config (`TransferConfig`)
```python
from dataslip import ParquetEndpoint, SqliteEndpoint, TransferConfig

job = TransferConfig(
    source=ParquetEndpoint(
        "./out/sample_1m.parquet",
        include_columns=("customer_ID", "S_2", "P_2", "B_1", "B_2", "D_43"),
    ),
    target=SqliteEndpoint("./out/clean.db", "accounts"),
    rename={"customer_ID": "account_id", "S_2": "statement_date"},
    cast={"P_2": "float64", "B_1": "float32", "B_2": "utf8", "D_43": "float64"},
    mode="truncate_load",
    checkpoint="./dataslip_state.db",
    max_arrow_memory_mb=512,
    auto=True,           # auto-halves batch_rows if a wide table exceeds memory cap
    show_progress=True,  # live spinner + bytes written on stderr
)
report = job.run()
print(report)
```

Supported `cast` target types: `"int64"`, `"int32"`, `"float64"`, `"float32"`, `"utf8"`, `"bool"` (empty strings → `NULL`; supports `Dictionary` columns).

Supported `mode` values: `"truncate_load"` (default), `"append"`, `"upsert"`, `"merge"`, `"staging_swap"`.

### 4. Compare SQLite Tables (Tier 1 Short-Circuit + Tier 3 Diff)
```python
import dataslip

res = dataslip.compare_sqlite_tables(
    "source.db", "target.db", "orders",
    keys=["id"], columns=["customer", "amount"],
)
print(res["short_circuited_tier1"], res["sample_diffs"])
```

## Build From Source
```bash
python -m pip install maturin
python -m maturin build --release --manifest-path crates/dataslip-python/Cargo.toml --out dist
python -m pip install dist/dataslip-*.whl
```

## License
Apache-2.0
