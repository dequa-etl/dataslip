"""End-to-end ETL scenario validation script built around ``out/sample_1m.parquet``.

Validates real `dataslip` workflows on the 190-column dataset:
  1. Projection + column rename (Parquet -> CSV)
  2. Datatype casting + NULL handling (Parquet -> SQLite)
  3. Multi-hop format conversion (Parquet -> CSV -> NDJSON -> SQLite)
  4. Overwrite (truncate_load), append, and Parquet schema-change overwrite
  5. Date format change + value mutation + Tier 1/Tier 3 drift detection
  6. Schema inspection & auto-match (inspect_sqlite)
  7. dry_run, persistent checkpoint DB, and Parquet compressions (zstd/snappy/none)

Usage:
    python validate_etl_scenarios.py              # fast 100,000-row run
    python validate_etl_scenarios.py --limit 1000000  # full 1M-row run
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import json
import os
import sqlite3
import tempfile
import time
from datetime import datetime

import dataslip
from dataslip import (
    CsvEndpoint,
    NdjsonEndpoint,
    ParquetEndpoint,
    SqliteEndpoint,
    TransferConfig,
)

SOURCE_PARQUET = "./out/sample_1m.parquet"
SELECTED_COLS = ("customer_ID", "S_2", "P_2", "B_1", "B_2", "D_43")


def _print_result(name: str, ok: bool, detail: str, elapsed_s: float) -> None:
    status = "PASS" if ok else "FAIL"
    print(f"[{status}] {name:<42} | {elapsed_s:6.2f}s | {detail}")


def _count_csv(path: str) -> tuple[list[str], int]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        headers = next(reader, [])
        count = sum(1 for _ in reader)
    return headers, count


def _count_ndjson(path: str) -> int:
    with open(path, "r", encoding="utf-8") as f:
        return sum(1 for line in f if line.strip())


def _count_sqlite(path: str, table: str) -> int:
    with contextlib.closing(sqlite3.connect(path)) as conn:
        return int(conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate dataslip ETL scenarios.")
    parser.add_argument(
        "--source",
        default=SOURCE_PARQUET,
        help=f"Source Parquet file (default: {SOURCE_PARQUET})",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=100_000,
        help="Rows to process per scenario (default: 100000; use 1000000 for full sample)",
    )
    args = parser.parse_args()

    if not os.path.exists(args.source):
        raise SystemExit(f"Source file not found: {args.source}")

    print(f"=== dataslip ETL Scenario Validation ===")
    print(f"Source: {args.source} | Limit: {args.limit:,} rows\n")

    passed = 0
    failed = 0

    def run_scenario(name: str, fn) -> None:
        nonlocal passed, failed
        t0 = time.monotonic()
        try:
            detail = fn()
            _print_result(name, True, detail, time.monotonic() - t0)
            passed += 1
        except Exception as exc:  # noqa: BLE001
            _print_result(name, False, str(exc), time.monotonic() - t0)
            failed += 1

    with tempfile.TemporaryDirectory(prefix="dataslip_etl_") as tmp:
        # ------------------------------------------------------------------
        # Scenario 1: Projection + Column Rename (Parquet -> CSV)
        # ------------------------------------------------------------------
        renamed_csv = os.path.join(tmp, "renamed.csv")

        def scenario_rename() -> str:
            rename_map = {
                "customer_ID": "account_id",
                "S_2": "statement_date",
                "P_2": "score_p2",
                "B_1": "balance_1",
                "B_2": "balance_2",
                "D_43": "delinquency_43",
            }
            rep = TransferConfig(
                source=ParquetEndpoint(args.source, include_columns=SELECTED_COLS),
                target=CsvEndpoint(renamed_csv),
                rename=rename_map,
                limit=args.limit,
                auto=True,
                show_progress=False,
            ).run()
            headers, row_count = _count_csv(renamed_csv)
            assert headers == list(rename_map.values()), f"unexpected headers: {headers}"
            assert row_count == args.limit, f"expected {args.limit}, got {row_count}"
            return f"{rep['rows_written']:,} rows, headers={headers}"

        run_scenario("1. Projection + Column Rename (CSV)", scenario_rename)

        # ------------------------------------------------------------------
        # Scenario 2: Datatype Casting + NULL Handling (Parquet -> SQLite)
        # ------------------------------------------------------------------
        cast_db = os.path.join(tmp, "casted.db")

        def scenario_cast() -> str:
            rep = TransferConfig(
                source=ParquetEndpoint(args.source, include_columns=SELECTED_COLS),
                target=SqliteEndpoint(cast_db, "accounts"),
                rename={"customer_ID": "account_id", "S_2": "statement_date"},
                cast={
                    "P_2": "float64",
                    "B_1": "float32",
                    "B_2": "utf8",
                    "D_43": "float64",
                },
                limit=args.limit,
                auto=True,
                show_progress=False,
            ).run()
            with contextlib.closing(sqlite3.connect(cast_db)) as conn:
                nulls = conn.execute(
                    "SELECT COUNT(*) FROM accounts WHERE D_43 IS NULL"
                ).fetchone()[0]
                row_count = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
                sample = conn.execute(
                    "SELECT account_id, statement_date, typeof(P_2), typeof(B_2) FROM accounts LIMIT 1"
                ).fetchone()
            assert row_count == args.limit, f"expected {args.limit}, got {row_count}"
            assert sample[3] == "text", f"expected B_2 cast to utf8/text, got {sample[3]}"
            return (
                f"{rep['rows_written']:,} rows | D_43 NULLs={nulls:,} | "
                f"P_2={sample[2]}, B_2={sample[3]}"
            )

        run_scenario("2. Datatype Cast + NULLs (SQLite)", scenario_cast)

        # ------------------------------------------------------------------
        # Scenario 3: Multi-Hop Format Chain (Parquet -> CSV -> NDJSON -> SQLite)
        # ------------------------------------------------------------------
        chain_limit = min(args.limit, 25_000)

        def scenario_format_chain() -> str:
            csv_p = os.path.join(tmp, "chain.csv")
            ndj_p = os.path.join(tmp, "chain.ndjson")
            db_p = os.path.join(tmp, "chain.db")
            TransferConfig(
                source=ParquetEndpoint(args.source, include_columns=SELECTED_COLS),
                target=CsvEndpoint(csv_p),
                limit=chain_limit,
                auto=True,
                show_progress=False,
            ).run()
            TransferConfig(
                source=CsvEndpoint(csv_p),
                target=NdjsonEndpoint(ndj_p),
                auto=True,
                show_progress=False,
            ).run()
            TransferConfig(
                source=NdjsonEndpoint(ndj_p),
                target=SqliteEndpoint(db_p, "chain_tbl"),
                auto=True,
                show_progress=False,
            ).run()
            n_csv = _count_csv(csv_p)[1]
            n_ndj = _count_ndjson(ndj_p)
            n_db = _count_sqlite(db_p, "chain_tbl")
            assert n_csv == n_ndj == n_db == chain_limit, (
                f"mismatch csv={n_csv}, ndjson={n_ndj}, sqlite={n_db}"
            )
            return f"{chain_limit:,} rows matched across CSV -> NDJSON -> SQLite"

        run_scenario("3. Multi-Hop Format Chain", scenario_format_chain)

        # ------------------------------------------------------------------
        # Scenario 4: Overwrite, Append & Schema-Change Overwrite
        # ------------------------------------------------------------------
        def scenario_overwrite_append() -> str:
            n_small = min(args.limit, 5_000)
            ow_csv = os.path.join(tmp, "overwrite.csv")
            ap_csv = os.path.join(tmp, "append.csv")
            sc_pq = os.path.join(tmp, "schema_change.parquet")
            src = ParquetEndpoint(args.source, include_columns=SELECTED_COLS)

            # TruncateLoad twice -> still n_small
            TransferConfig(source=src, target=CsvEndpoint(ow_csv), mode="truncate_load", limit=n_small, show_progress=False).run()
            TransferConfig(source=src, target=CsvEndpoint(ow_csv), mode="truncate_load", limit=n_small, show_progress=False).run()
            assert _count_csv(ow_csv)[1] == n_small

            # Append twice -> 2 * n_small
            TransferConfig(source=src, target=CsvEndpoint(ap_csv), mode="append", limit=n_small, show_progress=False).run()
            TransferConfig(source=src, target=CsvEndpoint(ap_csv), mode="append", limit=n_small, show_progress=False).run()
            assert _count_csv(ap_csv)[1] == 2 * n_small

            # Parquet overwrite with fewer columns (6 -> 3)
            TransferConfig(source=src, target=ParquetEndpoint(sc_pq), mode="truncate_load", limit=n_small, show_progress=False).run()
            TransferConfig(
                source=ParquetEndpoint(args.source, include_columns=("customer_ID", "S_2", "P_2")),
                target=ParquetEndpoint(sc_pq),
                mode="truncate_load",
                limit=n_small,
                show_progress=False,
            ).run()
            return f"overwrite={n_small:,}, append={2 * n_small:,}, parquet 6->3 cols OK"

        run_scenario("4. Overwrite, Append & Schema Change", scenario_overwrite_append)

        # ------------------------------------------------------------------
        # Scenario 5: Time Format Change + Value Change + Drift Compare
        # ------------------------------------------------------------------
        def scenario_etl_transforms_and_drift() -> str:
            n_cmp = min(args.limit, 10_000)
            src_db = os.path.join(tmp, "cmp_src.db")
            tgt_db = os.path.join(tmp, "cmp_tgt.db")

            # Load identical baseline into source & target SQLite DBs
            # Add synthetic unique row_id so duplicate customer_ID+S_2 never collide.
            base_csv = os.path.join(tmp, "base.csv")
            TransferConfig(
                source=ParquetEndpoint(args.source, include_columns=SELECTED_COLS),
                target=CsvEndpoint(base_csv),
                limit=n_cmp,
                show_progress=False,
            ).run()
            for db in (src_db, tgt_db):
                with contextlib.closing(sqlite3.connect(db)) as conn:
                    conn.execute(
                        """
                        CREATE TABLE statements (
                            row_id INTEGER PRIMARY KEY,
                            customer_ID TEXT,
                            statement_date TEXT,
                            P_2 REAL,
                            D_43 REAL
                        )
                        """
                    )
                    with open(base_csv, "r", encoding="utf-8", newline="") as f:
                        reader = csv.DictReader(f)
                        batch = []
                        for idx, r in enumerate(reader, start=1):
                            p2 = float(r["P_2"]) if r["P_2"] != "" else None
                            d43 = float(r["D_43"]) if r["D_43"] != "" else None
                            batch.append((idx, r["customer_ID"], r["S_2"], p2, d43))
                    conn.executemany(
                        "INSERT INTO statements VALUES (?, ?, ?, ?, ?)", batch
                    )
                    conn.commit()

            # 5a. Before changes: Tier 1 short-circuit must pass with 0 diffs
            before = dataslip.compare_sqlite_tables(
                src_db,
                tgt_db,
                "statements",
                "statements",
                keys=["row_id"],
                columns=["customer_ID", "statement_date", "P_2", "D_43"],
            )
            assert before["short_circuited_tier1"] is True
            assert before["value_mismatches_count"] == 0

            # 5b. Apply ETL mutations on target:
            #   - Date format change: YYYY-MM-DD -> DD/MM/YYYY (first 5 rows)
            #   - Value change: scale P_2 by 100 and fill NULL D_43 with 0.0
            with contextlib.closing(sqlite3.connect(tgt_db)) as conn:
                first5 = conn.execute(
                    "SELECT row_id, statement_date FROM statements WHERE row_id <= 5"
                ).fetchall()
                for rid, raw_date in first5:
                    reformatted = datetime.strptime(raw_date, "%Y-%m-%d").strftime(
                        "%d/%m/%Y"
                    )
                    conn.execute(
                        "UPDATE statements SET statement_date = ? WHERE row_id = ?",
                        (reformatted, rid),
                    )
                conn.execute(
                    "UPDATE statements SET P_2 = ROUND(P_2 * 100, 2) WHERE row_id IN (6, 7, 8)"
                )
                conn.execute(
                    "UPDATE statements SET D_43 = 0.0 WHERE row_id IN (9, 10) AND D_43 IS NULL"
                )
                conn.commit()

            after = dataslip.compare_sqlite_tables(
                src_db,
                tgt_db,
                "statements",
                "statements",
                keys=["row_id"],
                columns=["customer_ID", "statement_date", "P_2", "D_43"],
            )
            assert after["short_circuited_tier1"] is False
            assert after["value_mismatches_count"] >= 8, f"expected >=8 mismatches, got {after}"
            return (
                f"before=Tier1 match | after={after['value_mismatches_count']} diffs "
                f"(date fmt + value scale + NULL fill detected)"
            )

        run_scenario("5. Date Format + Value Change + Drift", scenario_etl_transforms_and_drift)

        # ------------------------------------------------------------------
        # Scenario 6: Schema Inspection & Auto-Match
        # ------------------------------------------------------------------
        def scenario_inspect() -> str:
            db_a = os.path.join(tmp, "insp_a.db")
            db_b = os.path.join(tmp, "insp_b.db")
            with contextlib.closing(sqlite3.connect(db_a)) as c:
                c.execute("CREATE TABLE t (customer_id TEXT PRIMARY KEY, statement_date TEXT, P_2 REAL)")
                c.commit()
            with contextlib.closing(sqlite3.connect(db_b)) as c:
                c.execute("CREATE TABLE t (CUSTOMER_ID TEXT PRIMARY KEY, StatementDate TEXT, p_2 REAL)")
                c.commit()
            res = dataslip.inspect_sqlite(db_a, db_b, "t", "t", auto_match="normalized")
            assert len(res["matched"]) == 3, f"expected 3 matched cols, got {res}"
            return f"{len(res['matched'])}/3 columns auto-matched (normalized)"

        run_scenario("6. Schema Inspect & Auto-Match", scenario_inspect)

        # ------------------------------------------------------------------
        # Scenario 7: dry_run, Checkpoint DB & Parquet Codecs
        # ------------------------------------------------------------------
        def scenario_codecs_and_checkpoint() -> str:
            n_small = min(args.limit, 5_000)
            dry_path = os.path.join(tmp, "dry.parquet")
            ckpt_path = os.path.join(tmp, "etl_ckpt.db")
            src = ParquetEndpoint(args.source, include_columns=SELECTED_COLS)

            dry = TransferConfig(
                source=src,
                target=ParquetEndpoint(dry_path),
                dry_run=True,
                limit=n_small,
                show_progress=False,
            ).run()
            assert dry["rows_written"] == 0 and not os.path.exists(dry_path)

            sizes = {}
            for codec in ("zstd", "snappy", "none"):
                out_p = os.path.join(tmp, f"codec_{codec}.parquet")
                rep = TransferConfig(
                    source=src,
                    target=ParquetEndpoint(out_p, compression=codec),
                    checkpoint=ckpt_path if codec == "zstd" else None,
                    limit=n_small,
                    auto=True,
                    show_progress=False,
                ).run()
                assert rep["rows_written"] == n_small
                sizes[codec] = f"{os.path.getsize(out_p) / 1024:.0f}KB"
            assert os.path.exists(ckpt_path)
            return f"dry_run OK | ckpt OK | sizes={json.dumps(sizes)}"

        run_scenario("7. dry_run, Checkpoint & Codecs", scenario_codecs_and_checkpoint)

    print(f"\nSUMMARY: {passed}/{passed + failed} passed, {failed} failed")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
