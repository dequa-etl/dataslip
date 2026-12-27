"""Typed dataclass configuration models for ``dataslip``.

Use these models when you want structured, IDE-friendly configuration with
rich hover documentation and ``.run()`` execution, or keep using the shorthand
string / helper-dict API on ``dataslip.transfer(...)``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
import sys
import threading
import time
from typing import Any, Dict, Literal, Optional, Tuple, Union

WriteMode = Literal["append", "upsert", "merge", "truncate_load", "staging_swap"]
Compression = Literal["zstd", "snappy", "none"]
AutoMatchMode = Literal["exact", "normalized", "synonyms", "fuzzy"]


@dataclass(frozen=True)
class SqliteEndpoint:
    """Local SQLite database table endpoint (source or target).

    Args:
        path (str): Path to the ``.db`` / ``.sqlite`` file
            (e.g. ``"./data/source.db"``).
        table (str): Table name inside the SQLite database (e.g. ``"orders"``).
        include_columns (tuple[str, ...] | None): Optional subset of columns to
            read when used as a source. ``None`` reads all columns.

    Examples:
        SQLite -> Parquet::

            TransferConfig(
                source=SqliteEndpoint("./data/source.db", "orders"),
                target=ParquetEndpoint("./out/orders.parquet"),
            ).run()

        SQLite -> CSV (selected columns)::

            TransferConfig(
                source=SqliteEndpoint("./data/source.db", "orders", ("id", "amount")),
                target=CsvEndpoint("./out/orders.csv"),
            ).run()
    """

    path: str
    table: str
    include_columns: Optional[Tuple[str, ...]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to the dict format accepted by ``dataslip.transfer(...)``."""
        d: Dict[str, Any] = {
            "connector": "sqlite",
            "path": self.path,
            "table": self.table,
        }
        if self.include_columns is not None:
            d["include_columns"] = list(self.include_columns)
        return d


@dataclass(frozen=True)
class ParquetEndpoint:
    """Local Apache Parquet file endpoint (source or target).

    Supports streaming reads and writes in bounded memory (including
    ``Dictionary``-encoded columns).

    Args:
        path (str): Path to the ``.parquet`` file
            (e.g. ``"./out/orders.parquet"``).
        compression (Literal["zstd", "snappy", "none"]): Compression codec used
            when writing Parquet files. Default: ``"zstd"``.
        table (str | None): Optional logical table name for logs/checkpoints.
            Defaults to ``path`` when ``None``.
        include_columns (tuple[str, ...] | None): Optional subset of columns to
            read when used as a source. ``None`` reads all columns.

    Examples:
        Parquet -> CSV::

            TransferConfig(
                source=ParquetEndpoint("./data/orders.parquet"),
                target=CsvEndpoint("./out/orders.csv"),
            ).run()

        CSV -> Parquet (snappy, selected columns)::

            TransferConfig(
                source=CsvEndpoint("./data/orders.csv", include_columns=("id", "amount")),
                target=ParquetEndpoint("./out/orders.parquet", compression="snappy"),
            ).run()

        Parquet -> NDJSON::

            TransferConfig(
                source=ParquetEndpoint("./data/orders.parquet"),
                target=NdjsonEndpoint("./out/orders.ndjson"),
            ).run()
    """

    path: str
    compression: Compression = "zstd"
    table: Optional[str] = None
    include_columns: Optional[Tuple[str, ...]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to the dict format accepted by ``dataslip.transfer(...)``."""
        d: Dict[str, Any] = {
            "connector": "parquet",
            "path": self.path,
            "compression": self.compression,
            "table": self.table or self.path,
        }
        if self.include_columns is not None:
            d["include_columns"] = list(self.include_columns)
        return d


@dataclass(frozen=True)
class CsvEndpoint:
    """Local CSV file endpoint (source or target).

    Args:
        path (str): Path to the ``.csv`` file (e.g. ``"./data/orders.csv"``).
        table (str | None): Optional logical table name for logs/checkpoints.
            Defaults to ``path`` when ``None``.
        include_columns (tuple[str, ...] | None): Optional subset of columns to
            read when used as a source. ``None`` reads all columns.

    Examples:
        CSV -> Parquet::

            TransferConfig(
                source=CsvEndpoint("./data/orders.csv"),
                target=ParquetEndpoint("./out/orders.parquet", compression="zstd"),
            ).run()

        CSV -> SQLite::

            TransferConfig(
                source=CsvEndpoint("./data/orders.csv"),
                target=SqliteEndpoint("./out/target.db", "orders"),
            ).run()
    """

    path: str
    table: Optional[str] = None
    include_columns: Optional[Tuple[str, ...]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to the dict format accepted by ``dataslip.transfer(...)``."""
        d: Dict[str, Any] = {
            "connector": "csv",
            "path": self.path,
            "table": self.table or self.path,
        }
        if self.include_columns is not None:
            d["include_columns"] = list(self.include_columns)
        return d


@dataclass(frozen=True)
class NdjsonEndpoint:
    """Local NDJSON (newline-delimited JSON) file endpoint (source or target).

    Args:
        path (str): Path to the ``.ndjson``, ``.jsonl``, or ``.json`` file
            (e.g. ``"./data/events.ndjson"``).
        table (str | None): Optional logical table name for logs/checkpoints.
            Defaults to ``path`` when ``None``.
        include_columns (tuple[str, ...] | None): Optional subset of columns to
            read when used as a source. ``None`` reads all columns.

    Examples:
        NDJSON -> Parquet::

            TransferConfig(
                source=NdjsonEndpoint("./data/events.ndjson"),
                target=ParquetEndpoint("./out/events.parquet"),
            ).run()

        NDJSON -> CSV::

            TransferConfig(
                source=NdjsonEndpoint("./data/events.ndjson"),
                target=CsvEndpoint("./out/events.csv"),
            ).run()
    """

    path: str
    table: Optional[str] = None
    include_columns: Optional[Tuple[str, ...]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to the dict format accepted by ``dataslip.transfer(...)``."""
        d: Dict[str, Any] = {
            "connector": "ndjson",
            "path": self.path,
            "table": self.table or self.path,
        }
        if self.include_columns is not None:
            d["include_columns"] = list(self.include_columns)
        return d


@dataclass(frozen=True)
class PostgresEndpoint:
    """PostgreSQL table endpoint (source or target).

    Reads the connection URI from the environment variable named by ``uri_env``
    so credentials are never hardcoded in Python source files.

    Args:
        uri_env (str): Name of the environment variable containing the
            PostgreSQL URI (e.g. ``"MY_PG_URL"``).
        table (str): Table name, optionally schema-qualified
            (e.g. ``"orders"`` or ``"public.orders"``).
        schema (str | None): Optional schema override (e.g. ``"public"``).
            When ``None``, schema is parsed from ``table`` if present.
        include_columns (tuple[str, ...] | None): Optional subset of columns to
            read when used as a source. ``None`` reads all columns.

    Examples:
        PostgreSQL -> Parquet::

            TransferConfig(
                source=PostgresEndpoint("MY_PG_URL", "orders", schema="public"),
                target=ParquetEndpoint("./out/orders.parquet"),
            ).run()

        SQLite -> PostgreSQL (upsert)::

            TransferConfig(
                source=SqliteEndpoint("./data/source.db", "orders"),
                target=PostgresEndpoint("MY_PG_URL", "public.orders"),
                mode="upsert",
            ).run()
    """

    uri_env: str
    table: str
    schema: Optional[str] = None
    include_columns: Optional[Tuple[str, ...]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to the dict format accepted by ``dataslip.transfer(...)``."""
        d: Dict[str, Any] = {
            "connector": "postgres",
            "uri_env": self.uri_env,
            "table": self.table,
        }
        if self.schema is not None:
            d["schema"] = self.schema
        if self.include_columns is not None:
            d["include_columns"] = list(self.include_columns)
        return d


EndpointLike = Union[
    str,
    Dict[str, Any],
    SqliteEndpoint,
    ParquetEndpoint,
    CsvEndpoint,
    NdjsonEndpoint,
    PostgresEndpoint,
]


def _normalize_endpoint(endpoint: EndpointLike) -> Union[str, Dict[str, Any]]:
    if isinstance(
        endpoint,
        (SqliteEndpoint, ParquetEndpoint, CsvEndpoint, NdjsonEndpoint, PostgresEndpoint),
    ):
        return endpoint.to_dict()
    return endpoint


def _fmt_bytes(num_bytes: int) -> str:
    value = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024.0 or unit == "TB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024.0
    return f"{value:.1f} TB"


def _endpoint_label(endpoint: EndpointLike) -> str:
    if isinstance(endpoint, str):
        return endpoint
    if isinstance(endpoint, dict):
        return str(endpoint.get("path") or endpoint.get("table") or endpoint.get("connector"))
    return getattr(endpoint, "path", None) or getattr(endpoint, "table", None) or ""


def _endpoint_file_path(endpoint: EndpointLike) -> Optional[str]:
    if isinstance(endpoint, (ParquetEndpoint, CsvEndpoint, NdjsonEndpoint)):
        return endpoint.path
    if isinstance(endpoint, dict) and endpoint.get("connector") in ("parquet", "csv", "ndjson"):
        p = endpoint.get("path")
        return str(p) if p else None
    return None


@dataclass(frozen=True)
class TransferConfig:
    """Reusable, typed transfer job configuration with a ``.run()`` method.

    Supports any combination of ``sqlite``, ``parquet``, ``csv``, ``ndjson``,
    and ``postgres`` endpoints.

    Args:
        source (str | dict | Endpoint): Source shorthand string, helper dict,
            or endpoint dataclass.
        target (str | dict | Endpoint): Target shorthand string, helper dict,
            or endpoint dataclass.
        mode (Literal["append", "upsert", "merge", "truncate_load", "staging_swap"]):
            Write mode. Default: ``"truncate_load"``.
        create_if_missing (bool): Create the target table if missing.
            Default: ``True``.
        batch_rows (int): Rows per Apache Arrow RecordBatch. Default: ``10000``.
        read_parallelism (int): Reader parallelism. Default: ``1``.
        max_arrow_memory_mb (int): Upper bound for Arrow memory budget (MB).
            Default: ``512`` (matches the CLI default). If a wide table produces
            an oversized batch for this budget, ``.run()`` automatically halves
            ``batch_rows`` and retries so the transfer fits inside the cap.
        checkpoint (str | None): Optional path to a persistent SQLite WAL
            checkpoint DB for resume support. Default: ``None``.
        pipeline_name (str | None): Optional custom job name. Default: ``None``.
        dry_run (bool): Validate and plan without writing data. Default: ``False``.
        limit (int | None): Optional maximum number of rows to transfer.
            Default: ``None`` (no limit).
        rename (dict[str, str] | None): Optional column rename mapping
            ``{"source_col": "target_col"}``. Default: ``None``.
        cast (dict[str, str] | None): Optional column datatype cast mapping
            ``{"col_name": "int64" | "int32" | "float64" | "float32" | "utf8" | "bool"}``.
            Default: ``None``.
        extra_tags (dict[str, str]): Optional user metadata tags (not sent to
            the Rust engine). Default: ``{}``.
        auto (bool): When ``True`` (default), automatically tunes execution
            settings on ``.run()`` — e.g. shrinking ``batch_rows`` and retrying
            when a wide table triggers an ``oversized batch`` error under
            ``max_arrow_memory_mb``. Set ``False`` to run strictly with the
            exact ``batch_rows`` you specified.
        show_progress (bool): Show a live spinner with elapsed time and output
            file size written to ``stderr`` while transferring. Default: ``True``.

    Returns (from ``.run()``):
        ``dict[str, Any]`` with ``job_id``, ``status``, ``rows_read``,
        ``rows_written``, ``bytes_transferred``, ``peak_arrow_memory_bytes``,
        and ``duration_ms``.

    Example:
        ```python
        from dataslip import ParquetEndpoint, SqliteEndpoint, TransferConfig

        report = TransferConfig(
            source=SqliteEndpoint("./data/source.db", "orders"),
            target=ParquetEndpoint("./out/orders.parquet", compression="zstd"),
            auto=True,
        ).run()
        print(report)
        ```
    """

    source: EndpointLike
    target: EndpointLike
    mode: WriteMode = "truncate_load"
    create_if_missing: bool = True
    batch_rows: int = 10000
    read_parallelism: int = 1
    max_arrow_memory_mb: int = 512
    checkpoint: Optional[str] = None
    pipeline_name: Optional[str] = None
    dry_run: bool = False
    limit: Optional[int] = None
    rename: Optional[Dict[str, str]] = None
    cast: Optional[Dict[str, str]] = None
    extra_tags: Dict[str, str] = field(default_factory=dict)
    auto: bool = True
    show_progress: bool = True

    def run(self) -> Dict[str, Any]:
        """Execute this transfer using the native Rust ``TransferEngine``.

        When ``auto=True`` (default), automatically shrinks ``batch_rows`` and
        retries if a wide table triggers an ``oversized batch`` error under
        ``max_arrow_memory_mb``.
        """
        from .dataslip import transfer as _rust_transfer

        src = _normalize_endpoint(self.source)
        tgt = _normalize_endpoint(self.target)
        current_batch_rows = max(1, self.batch_rows)
        stop_event = threading.Event()
        start_time = time.monotonic()
        target_file = _endpoint_file_path(self.target)
        src_label = os.path.basename(_endpoint_label(self.source)) or _endpoint_label(self.source)
        tgt_label = os.path.basename(_endpoint_label(self.target)) or _endpoint_label(self.target)
        spinner_thread: Optional[threading.Thread] = None

        if self.show_progress and sys.stderr.isatty():
            def _spin() -> None:
                frames = ("|", "/", "-", "\\")
                idx = 0
                while not stop_event.wait(0.2):
                    elapsed = time.monotonic() - start_time
                    size_part = ""
                    if target_file and os.path.exists(target_file):
                        try:
                            size_part = f" | written: {_fmt_bytes(os.path.getsize(target_file))}"
                        except OSError:
                            pass
                    frame = frames[idx % len(frames)]
                    idx += 1
                    sys.stderr.write(
                        f"\r[{frame}] {src_label} -> {tgt_label} | {elapsed:.1f}s{size_part}   "
                    )
                    sys.stderr.flush()

            spinner_thread = threading.Thread(target=_spin, daemon=True)
            spinner_thread.start()

        try:
            for attempt in range(9):
                try:
                    report = _rust_transfer(
                        source=src,
                        target=tgt,
                        mode=self.mode,
                        create_if_missing=self.create_if_missing,
                        batch_rows=current_batch_rows,
                        read_parallelism=self.read_parallelism,
                        max_arrow_memory_mb=self.max_arrow_memory_mb,
                        checkpoint=self.checkpoint,
                        pipeline_name=self.pipeline_name,
                        dry_run=self.dry_run,
                        limit=self.limit,
                        rename=self.rename,
                        cast=self.cast,
                    )
                    if spinner_thread is not None:
                        stop_event.set()
                        spinner_thread.join(timeout=1.0)
                        elapsed = time.monotonic() - start_time
                        rows = report.get("rows_written", 0)
                        size_part = ""
                        if target_file and os.path.exists(target_file):
                            try:
                                size_part = f" | {_fmt_bytes(os.path.getsize(target_file))}"
                            except OSError:
                                pass
                        sys.stderr.write(
                            f"\r[OK] {src_label} -> {tgt_label} | {rows:,} rows{size_part} in {elapsed:.1f}s\n"
                        )
                        sys.stderr.flush()
                    return report
                except RuntimeError as exc:
                    if (
                        self.auto
                        and "oversized batch" in str(exc)
                        and current_batch_rows > 1
                        and attempt < 8
                    ):
                        current_batch_rows = max(1, current_batch_rows // 2)
                        continue
                    raise
            raise RuntimeError("unreachable")
        finally:
            if spinner_thread is not None and not stop_event.is_set():
                stop_event.set()
                spinner_thread.join(timeout=1.0)
                sys.stderr.write("\n")
                sys.stderr.flush()
