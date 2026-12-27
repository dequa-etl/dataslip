from typing import Any, Dict, Literal, Optional, Sequence, Tuple, Union

from .config import (
    AutoMatchMode as AutoMatchMode,
    Compression as Compression,
    CsvEndpoint as CsvEndpoint,
    NdjsonEndpoint as NdjsonEndpoint,
    ParquetEndpoint as ParquetEndpoint,
    PostgresEndpoint as PostgresEndpoint,
    SqliteEndpoint as SqliteEndpoint,
    TransferConfig as TransferConfig,
    WriteMode as WriteMode,
)

__version__: str

_WriteModeStr = Literal[
    "append",
    "upsert",
    "merge",
    "truncate_load",
    "staging_swap",
]
_CompressionStr = Literal["zstd", "snappy", "none"]
_AutoMatchStr = Literal["exact", "normalized", "synonyms", "fuzzy"]
_Endpoint = Union[str, Dict[str, Any]]

def canonical_hash(values: Sequence[Optional[str]]) -> Tuple[int, int]:
    """Compute a deterministic SHA-256 (hi64, lo64) hash for a single row.

    Used for cross-database row comparison. Distinguishes ``None`` (SQL NULL)
    from ``""`` (empty string).

    Args:
        values: Column values as strings or ``None``.

    Returns:
        Tuple ``(hi64, lo64)`` of two unsigned 64-bit integers.

    Example:
        ``hi, lo = dataslip.canonical_hash(["100", "alice", None])``
    """
    ...

def compare_sorted_hashes(
    source: Sequence[Tuple[str, int, int]],
    target: Sequence[Tuple[str, int, int]],
) -> Dict[str, Any]:
    """Diff two pre-sorted lists of ``(key, hi64, lo64)`` hashes in O(1) memory.

    Used when you already computed row hashes elsewhere and want to find
    missing or mismatched rows using a streaming two-cursor merge-join.

    Args:
        source: Primary-key sorted ``[(key, hi64, lo64), ...]`` from source.
        target: Primary-key sorted ``[(key, hi64, lo64), ...]`` from target.

    Returns:
        Dict with ``total_source_rows``, ``total_target_rows``, ``matched_rows``,
        ``missing_in_target_count``, ``missing_in_source_count``,
        ``value_mismatches_count``, ``missing_in_target``, ``missing_in_source``,
        and ``value_mismatches``.

    Example:
        ``h1 = dataslip.canonical_hash(["1", "alice"])``
        ``dataslip.compare_sorted_hashes([("1", *h1)], [("1", *h1)])``
    """
    ...

def inspect_sqlite(
    source_db: str,
    target_db: str,
    source_table: str,
    target_table: Optional[str] = None,
    auto_match: _AutoMatchStr = "normalized",
) -> Dict[str, Any]:
    """Inspect schemas and auto-match columns between two SQLite tables.

    Used before a transfer to verify how source columns map to target columns.

    Args:
        source_db: Path to the source SQLite database file.
        target_db: Path to the target SQLite database file.
        source_table: Table name in ``source_db``.
        target_table: Table name in ``target_db`` (defaults to ``source_table``).
        auto_match: Matching strategy — ``"exact"``, ``"normalized"`` (default),
            ``"synonyms"``, or ``"fuzzy"``.

    Returns:
        Dict with ``matched`` (list of ``(source, target, reason, confidence)``),
        ``unmatched_sources``, and ``unmatched_targets``.

    Example:
        ``dataslip.inspect_sqlite("src.db", "tgt.db", "orders", auto_match="normalized")``
    """
    ...

def compare_sqlite_tables(
    source_db: str,
    target_db: str,
    source_table: str,
    target_table: Optional[str] = None,
    keys: Sequence[str] = ...,
    columns: Sequence[str] = ...,
    max_sample_diffs: int = 25,
) -> Dict[str, Any]:
    """Compare two SQLite tables for data drift using Tier 1 + Tier 3 pushdown.

    Checks row counts and a streaming O(1)-memory fingerprint first. If they
    match, returns immediately (``short_circuited_tier1=True``). Otherwise runs
    a sorted merge-join diff and returns up to ``max_sample_diffs`` examples.

    Args:
        source_db: Path to the source SQLite database file.
        target_db: Path to the target SQLite database file.
        source_table: Source table name.
        target_table: Target table name (defaults to ``source_table``).
        keys: One or more primary-key column names (required).
        columns: Value columns to hash and compare.
        max_sample_diffs: Maximum number of diff entries to return (default ``25``).

    Returns:
        Dict with ``total_source_rows``, ``total_target_rows``, ``matched_rows``,
        ``missing_in_target_count``, ``missing_in_source_count``,
        ``value_mismatches_count``, ``short_circuited_tier1``,
        ``rows_transferred``, and ``sample_diffs``.

    Example:
        ``dataslip.compare_sqlite_tables("src.db", "tgt.db", "orders", keys=["id"], columns=["amount"])``
    """
    ...

def transfer_sqlite_to_parquet(
    source_db: str,
    table: str,
    parquet_path: str,
    batch_rows: int = 10000,
    max_arrow_memory_mb: int = 64,
) -> Dict[str, Any]:
    """Export a SQLite table to a local Parquet (zstd) file in bounded memory.

    Shorthand for ``dataslip.transfer(dataslip.sqlite(...), dataslip.parquet(...))``.

    Args:
        source_db: Path to the source SQLite database file.
        table: Table name to export.
        parquet_path: Destination ``.parquet`` file path.
        batch_rows: Rows per Arrow RecordBatch (default ``10000``).
        max_arrow_memory_mb: Upper bound for Arrow memory budget (default ``64``).

    Returns:
        Dict with ``job_id``, ``rows_read``, ``rows_written``,
        ``bytes_transferred``, ``peak_arrow_memory_bytes``, and ``duration_ms``.

    Example:
        ``dataslip.transfer_sqlite_to_parquet("src.db", "orders", "orders.parquet", batch_rows=10000)``
    """
    ...

def transfer_sqlite_to_sqlite(
    source_db: str,
    target_db: str,
    source_table: str,
    target_table: Optional[str] = None,
    write_mode: _WriteModeStr = "upsert",
    create_if_missing: bool = True,
    batch_rows: int = 10000,
    max_arrow_memory_mb: int = 64,
    checkpoint_path: Optional[str] = None,
) -> Dict[str, Any]:
    """Copy a table between two SQLite databases with optional WAL checkpointing.

    Args:
        source_db: Path to the source SQLite database file.
        target_db: Path to the target SQLite database file.
        source_table: Source table name.
        target_table: Target table name (defaults to ``source_table``).
        write_mode: ``"append"``, ``"upsert"`` (default), ``"merge"``,
            ``"truncate_load"``, or ``"staging_swap"``.
        create_if_missing: Create the target table if it does not exist.
        batch_rows: Rows per Arrow RecordBatch (default ``10000``).
        max_arrow_memory_mb: Upper bound for Arrow memory budget (default ``64``).
        checkpoint_path: Optional SQLite checkpoint DB path for resume support.

    Returns:
        Dict with ``job_id``, ``rows_read``, ``rows_written``,
        ``bytes_transferred``, ``peak_arrow_memory_bytes``, and ``duration_ms``.

    Example:
        ``dataslip.transfer_sqlite_to_sqlite("src.db", "tgt.db", "orders", write_mode="upsert")``
    """
    ...

def sqlite(
    path: str,
    table: str,
    include_columns: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Build a SQLite source/target config dict for ``dataslip.transfer(...)``.

    Args:
        path: Path to the ``.db`` / ``.sqlite`` file.
        table: Table name inside the SQLite database.
        include_columns: Optional subset of columns to read.

    Example:
        ``dataslip.transfer(dataslip.sqlite("src.db", "orders"), "orders.parquet")``
    """
    ...

def parquet(
    path: str,
    compression: _CompressionStr = "zstd",
    table: Optional[str] = None,
    include_columns: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Build a Parquet source/target config dict for ``dataslip.transfer(...)``.

    Args:
        path: Path to the ``.parquet`` file.
        compression: ``"zstd"`` (default), ``"snappy"``, or ``"none"``.
        table: Optional logical table name (defaults to ``path``).
        include_columns: Optional subset of columns to read.

    Example:
        ``dataslip.transfer("orders.csv", dataslip.parquet("orders.parquet", compression="snappy"))``
    """
    ...

def csv(
    path: str,
    table: Optional[str] = None,
    include_columns: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Build a CSV source/target config dict for ``dataslip.transfer(...)``.

    Args:
        path: Path to the ``.csv`` file.
        table: Optional logical table name (defaults to ``path``).
        include_columns: Optional subset of columns to read.

    Example:
        ``dataslip.transfer(dataslip.csv("orders.csv"), "orders.parquet")``
    """
    ...

def ndjson(
    path: str,
    table: Optional[str] = None,
    include_columns: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Build an NDJSON (newline-delimited JSON) config dict for ``dataslip.transfer(...)``.

    Args:
        path: Path to the ``.ndjson`` / ``.jsonl`` / ``.json`` file.
        table: Optional logical table name (defaults to ``path``).
        include_columns: Optional subset of columns to read.

    Example:
        ``dataslip.transfer(dataslip.ndjson("events.ndjson"), "events.parquet")``
    """
    ...

def postgres(
    uri_env: str,
    table: str,
    schema: Optional[str] = None,
    include_columns: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Build a PostgreSQL config dict for ``dataslip.transfer(...)``.

    Reads the connection URI from the environment variable named by ``uri_env``
    so credentials are never hardcoded in Python source files.

    Args:
        uri_env: Name of env var containing the Postgres URI
            (e.g. ``"MY_PG_URL"``).
        table: Table name, optionally schema-qualified (e.g. ``"public.orders"``).
        schema: Optional schema override (e.g. ``"public"``).
        include_columns: Optional subset of columns to read.

    Example:
        ``dataslip.transfer(dataslip.postgres("MY_PG_URL", "public.orders"), "orders.parquet")``
    """
    ...

def transfer(
    source: _Endpoint,
    target: _Endpoint,
    mode: _WriteModeStr = "truncate_load",
    create_if_missing: bool = True,
    batch_rows: int = 10000,
    read_parallelism: int = 1,
    max_arrow_memory_mb: int = 512,
    checkpoint: Optional[str] = None,
    pipeline_name: Optional[str] = None,
    dry_run: bool = False,
    limit: Optional[int] = None,
    rename: Optional[Dict[str, str]] = None,
    cast: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Transfer data between any two supported connectors (no YAML required).

    Supports ``sqlite``, ``parquet``, ``csv``, ``ndjson``, and ``postgres``.
    Each endpoint may be either a URI/path shorthand string or a dict returned
    by ``dataslip.sqlite()``, ``parquet()``, ``csv()``, ``ndjson()``, or
    ``postgres()``.

    Args:
        source: Shorthand string (e.g. ``"./orders.csv"``,
            ``"sqlite:///./src.db#orders"``, ``"env://PG_URL#public.orders"``)
            or helper dict.
        target: Destination shorthand string or helper dict. Supports
            ``"?compression=zstd|snappy|none"`` on Parquet paths.
        mode: Write mode — ``"append"``, ``"upsert"``, ``"merge"``,
            ``"truncate_load"`` (default), or ``"staging_swap"``.
        create_if_missing: Create target table if missing (default ``True``).
        batch_rows: Rows per Arrow RecordBatch (default ``10000``).
        read_parallelism: Reader parallelism (default ``1``).
        max_arrow_memory_mb: Upper bound for Arrow memory budget (default ``64``).
        checkpoint: Optional path to persistent SQLite WAL checkpoint DB.
        pipeline_name: Optional custom job name.
        dry_run: Validate and plan without writing data (default ``False``).
        limit: Optional maximum number of rows to transfer.

    Returns:
        Dict with ``job_id``, ``status``, ``rows_read``, ``rows_written``,
        ``bytes_transferred``, ``peak_arrow_memory_bytes``, and ``duration_ms``.

    Example:
        ``dataslip.transfer("sqlite:///./src.db#orders", "./out/orders.parquet?compression=snappy")``
    """
    ...
