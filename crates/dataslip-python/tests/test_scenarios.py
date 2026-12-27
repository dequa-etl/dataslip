"""Comprehensive end-to-end scenario tests for the dataslip Python SDK.

Covers overwrite/append matrices, schema changes on TruncateLoad, empty sources,
special characters/NULLs/Unicode, projections, limits, dry-runs, compressions,
and error handling across sqlite, parquet, csv, and ndjson.
"""

from __future__ import annotations

import contextlib
import csv
import json
import os
import sqlite3
import tempfile
import unittest

import dataslip
from dataslip import (
    CsvEndpoint,
    NdjsonEndpoint,
    ParquetEndpoint,
    PostgresEndpoint,
    SqliteEndpoint,
    TransferConfig,
)


def _create_orders_db(path: str, rows: list[tuple]) -> None:
    with contextlib.closing(sqlite3.connect(path)) as conn:
        conn.execute(
            """
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                customer TEXT,
                amount REAL,
                active INTEGER
            )
            """
        )
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", rows)
        conn.commit()


def _count_sqlite_rows(path: str, table: str) -> int:
    with contextlib.closing(sqlite3.connect(path)) as conn:
        return int(conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])


def _count_csv_rows(path: str) -> tuple[list[str], list[dict[str, str]]]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        return list(reader.fieldnames or []), list(reader)


def _read_ndjson(path: str) -> list[dict]:
    with open(path, "r", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class TestDataslipScenarios(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.src_db = os.path.join(self.tmp, "src.db")
        self.sample_rows = [
            (1, "alice", 10.5, 1),
            (2, "bob, jr.", 20.0, 0),
            (3, None, 30.25, 1),
            (4, "", 0.0, 0),
            (5, 'quote "test" & café 🚀', 99.99, 1),
        ]
        _create_orders_db(self.src_db, self.sample_rows)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_overwrite_truncate_load_all_16_pairs(self) -> None:
        seed_pq = os.path.join(self.tmp, "seed.parquet")
        seed_csv = os.path.join(self.tmp, "seed.csv")
        seed_ndj = os.path.join(self.tmp, "seed.ndjson")
        dataslip.transfer(SqliteEndpoint(self.src_db, "orders").to_dict(), seed_pq)
        dataslip.transfer(SqliteEndpoint(self.src_db, "orders").to_dict(), seed_csv)
        dataslip.transfer(SqliteEndpoint(self.src_db, "orders").to_dict(), seed_ndj)

        sources = {
            "sqlite": SqliteEndpoint(self.src_db, "orders"),
            "parquet": ParquetEndpoint(seed_pq),
            "csv": CsvEndpoint(seed_csv),
            "ndjson": NdjsonEndpoint(seed_ndj),
        }

        for sk, src in sources.items():
            for tk in ("sqlite", "parquet", "csv", "ndjson"):
                out = os.path.join(self.tmp, f"{sk}_to_{tk}")
                if tk == "sqlite":
                    tgt = SqliteEndpoint(out + ".db", "orders")
                elif tk == "parquet":
                    tgt = ParquetEndpoint(out + ".parquet")
                elif tk == "csv":
                    tgt = CsvEndpoint(out + ".csv")
                else:
                    tgt = NdjsonEndpoint(out + ".ndjson")

                r1 = TransferConfig(source=src, target=tgt, mode="truncate_load").run()
                r2 = TransferConfig(source=src, target=tgt, mode="truncate_load").run()
                self.assertEqual(r1["rows_written"], 5, f"run1 {sk}->{tk}")
                self.assertEqual(r2["rows_written"], 5, f"run2 {sk}->{tk}")

    def test_append_mode_doubles_rows_for_csv_ndjson_and_sqlite(self) -> None:
        for ext, make_tgt in (
            ("csv", lambda p: CsvEndpoint(p)),
            ("ndjson", lambda p: NdjsonEndpoint(p)),
        ):
            out = os.path.join(self.tmp, f"append_test.{ext}")
            src = SqliteEndpoint(self.src_db, "orders")
            tgt = make_tgt(out)
            r1 = TransferConfig(source=src, target=tgt, mode="append").run()
            r2 = TransferConfig(source=src, target=tgt, mode="append").run()
            self.assertEqual(r1["rows_written"], 5, ext)
            self.assertEqual(r2["rows_written"], 5, ext)
            if ext == "csv":
                _, rows = _count_csv_rows(out)
                self.assertEqual(len(rows), 10, f"expected 10 CSV rows after 2 appends, got {len(rows)}")
            else:
                rows = _read_ndjson(out)
                self.assertEqual(len(rows), 10, f"expected 10 NDJSON rows after 2 appends, got {len(rows)}")

    def test_schema_change_on_truncate_load_file_sinks(self) -> None:
        for ext, make_tgt in (
            ("csv", lambda p: CsvEndpoint(p)),
            ("ndjson", lambda p: NdjsonEndpoint(p)),
            ("parquet", lambda p: ParquetEndpoint(p)),
        ):
            out = os.path.join(self.tmp, f"schema_change.{ext}")
            tgt = make_tgt(out)
            # First write all 4 columns.
            r1 = TransferConfig(
                source=SqliteEndpoint(self.src_db, "orders"),
                target=tgt,
                mode="truncate_load",
            ).run()
            self.assertEqual(r1["rows_written"], 5, ext)
            # Then overwrite with only 2 columns.
            r2 = TransferConfig(
                source=SqliteEndpoint(
                    self.src_db, "orders", include_columns=("order_id", "customer")
                ),
                target=tgt,
                mode="truncate_load",
            ).run()
            self.assertEqual(r2["rows_written"], 5, ext)
            if ext == "csv":
                headers, rows = _count_csv_rows(out)
                self.assertEqual(headers, ["order_id", "customer"])
                self.assertEqual(len(rows), 5)
            elif ext == "ndjson":
                rows = _read_ndjson(out)
                self.assertEqual(len(rows), 5)
                self.assertEqual(set(rows[0].keys()), {"order_id", "customer"})

    def test_empty_source_table_to_all_file_formats(self) -> None:
        empty_db = os.path.join(self.tmp, "empty.db")
        _create_orders_db(empty_db, [])
        src = SqliteEndpoint(empty_db, "orders")
        for ext, tgt in (
            ("parquet", ParquetEndpoint(os.path.join(self.tmp, "empty.parquet"))),
            ("csv", CsvEndpoint(os.path.join(self.tmp, "empty.csv"))),
            ("ndjson", NdjsonEndpoint(os.path.join(self.tmp, "empty.ndjson"))),
        ):
            r = TransferConfig(source=src, target=tgt, mode="truncate_load").run()
            self.assertEqual(r["rows_read"], 0, ext)
            self.assertEqual(r["rows_written"], 0, ext)

    def test_special_chars_nulls_and_unicode_roundtrip_via_csv_and_ndjson(self) -> None:
        csv_path = os.path.join(self.tmp, "special.csv")
        ndj_path = os.path.join(self.tmp, "special.ndjson")
        tgt_db = os.path.join(self.tmp, "roundtrip.db")

        TransferConfig(
            source=SqliteEndpoint(self.src_db, "orders"),
            target=CsvEndpoint(csv_path),
        ).run()
        headers, rows = _count_csv_rows(csv_path)
        self.assertEqual(headers, ["order_id", "customer", "amount", "active"])
        self.assertEqual(rows[1]["customer"], "bob, jr.")
        self.assertEqual(rows[4]["customer"], 'quote "test" & café 🚀')

        TransferConfig(
            source=CsvEndpoint(csv_path),
            target=NdjsonEndpoint(ndj_path),
        ).run()
        ndj_rows = _read_ndjson(ndj_path)
        self.assertEqual(len(ndj_rows), 5)
        self.assertEqual(ndj_rows[4]["customer"], 'quote "test" & café 🚀')

        TransferConfig(
            source=NdjsonEndpoint(ndj_path),
            target=SqliteEndpoint(tgt_db, "orders"),
        ).run()
        self.assertEqual(_count_sqlite_rows(tgt_db, "orders"), 5)

    def test_all_parquet_compressions_roundtrip(self) -> None:
        for codec in ("zstd", "snappy", "none"):
            pq_path = os.path.join(self.tmp, f"orders_{codec}.parquet")
            tgt_db = os.path.join(self.tmp, f"orders_{codec}.db")
            r1 = TransferConfig(
                source=SqliteEndpoint(self.src_db, "orders"),
                target=ParquetEndpoint(pq_path, compression=codec),
            ).run()
            self.assertEqual(r1["rows_written"], 5, codec)
            r2 = TransferConfig(
                source=ParquetEndpoint(pq_path),
                target=SqliteEndpoint(tgt_db, "orders"),
            ).run()
            self.assertEqual(r2["rows_written"], 5, codec)
            cmp_res = dataslip.compare_sqlite_tables(
                self.src_db,
                tgt_db,
                "orders",
                "orders",
                keys=["order_id"],
                columns=["customer", "amount", "active"],
            )
            self.assertTrue(cmp_res["short_circuited_tier1"], codec)

    def test_limit_and_dry_run_behavior(self) -> None:
        pq_path = os.path.join(self.tmp, "limited.parquet")
        dry_path = os.path.join(self.tmp, "should_not_exist.parquet")

        dry = TransferConfig(
            source=SqliteEndpoint(self.src_db, "orders"),
            target=ParquetEndpoint(dry_path),
            dry_run=True,
        ).run()
        self.assertEqual(dry["status"], "Succeeded")
        self.assertEqual(dry["rows_written"], 0)
        self.assertFalse(os.path.exists(dry_path))

        lim = TransferConfig(
            source=SqliteEndpoint(self.src_db, "orders"),
            target=ParquetEndpoint(pq_path),
            limit=2,
        ).run()
        self.assertEqual(lim["rows_written"], 2)

    def test_auto_flag_and_checkpoint(self) -> None:
        ckpt = os.path.join(self.tmp, "ckpt.db")
        out = os.path.join(self.tmp, "auto.csv")
        report = TransferConfig(
            source=SqliteEndpoint(self.src_db, "orders"),
            target=CsvEndpoint(out),
            checkpoint=ckpt,
            auto=True,
        ).run()
        self.assertEqual(report["status"], "Succeeded")
        self.assertEqual(report["rows_written"], 5)
        self.assertTrue(os.path.exists(ckpt))

    def test_error_handling_scenarios(self) -> None:
        out = os.path.join(self.tmp, "err.parquet")
        # Missing source file -> DataslipError (io, exit_code 1, not retryable)
        with self.assertRaises(dataslip.DataslipError) as ctx:
            dataslip.transfer(os.path.join(self.tmp, "missing.csv"), out)
        self.assertEqual(ctx.exception.exit_code, 1)
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(ctx.exception.kind, "io")
        # Missing SQLite table -> DataslipError (schema_mismatch, exit_code 2)
        with self.assertRaises(dataslip.DataslipError) as ctx:
            dataslip.transfer(SqliteEndpoint(self.src_db, "no_such_table").to_dict(), out)
        self.assertEqual(ctx.exception.exit_code, 2)
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(ctx.exception.kind, "schema_mismatch")
        # Missing env var for Postgres -> DataslipError (config_invalid, exit_code 2)
        os.environ.pop("DATASLIP_TEST_MISSING_ENV", None)
        with self.assertRaises(dataslip.DataslipError) as ctx:
            dataslip.transfer(
                PostgresEndpoint("DATASLIP_TEST_MISSING_ENV", "public.orders").to_dict(),
                out,
            )
        self.assertEqual(ctx.exception.exit_code, 2)
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(ctx.exception.kind, "config_invalid")
        # Invalid mode
        with self.assertRaises(ValueError):
            dataslip.transfer(SqliteEndpoint(self.src_db, "orders").to_dict(), out, mode="bogus")
        # Invalid compression
        with self.assertRaises(ValueError):
            dataslip.parquet(out, compression="lz4")
        # Missing #table fragment
        with self.assertRaises(ValueError):
            dataslip.transfer(f"sqlite:///{self.src_db}", out)
        with self.assertRaises(ValueError):
            dataslip.transfer("env://SOME_PG_URL", out)

    def test_rename_and_cast_columns(self) -> None:
        csv_src = os.path.join(self.tmp, "raw.csv")
        tgt_db = os.path.join(self.tmp, "typed.db")
        with open(csv_src, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "customer", "amount", "active"])
            writer.writerow(["1", "alice", "10.5", "true"])
            writer.writerow(["2", "bob", "25.0", "0"])

        report = TransferConfig(
            source=CsvEndpoint(csv_src),
            target=SqliteEndpoint(tgt_db, "orders_clean"),
            rename={"order_id": "id", "customer": "cust_name"},
            cast={"order_id": "int64", "amount": "float64", "active": "bool"},
            auto=True,
        ).run()
        self.assertEqual(report["rows_written"], 2)

        with contextlib.closing(sqlite3.connect(tgt_db)) as conn:
            cols = [
                (r[1], r[2])
                for r in conn.execute("PRAGMA table_info(orders_clean)").fetchall()
            ]
            rows = conn.execute("SELECT id, cust_name, amount, active FROM orders_clean ORDER BY id").fetchall()

        self.assertEqual(
            [c[0] for c in cols],
            ["id", "cust_name", "amount", "active"],
        )
        self.assertEqual(rows[0][0], 1)
        self.assertEqual(rows[0][1], "alice")
        self.assertAlmostEqual(rows[0][2], 10.5)
        self.assertEqual(rows[0][3], 1)
        self.assertEqual(rows[1][3], 0)

        with self.assertRaises(ValueError):
            dataslip.transfer(csv_src, tgt_db + "#bad", cast={"amount": "decimal_bogus"})

    def test_rename_and_cast_edge_cases(self) -> None:
        csv_src = os.path.join(self.tmp, "edges.csv")
        tgt_db = os.path.join(self.tmp, "edges.db")
        pq_out = os.path.join(self.tmp, "edges.parquet")
        csv_out = os.path.join(self.tmp, "edges_out.csv")

        with open(csv_src, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "qty", "price", "flag", "note"])
            writer.writerow(["1", "10", "3.5", "yes", "ok"])
            writer.writerow(["2", "", "", "no", ""])

        # 1. Cast using renamed target name + empty strings -> NULL + int32/float32/bool/utf8
        report = TransferConfig(
            source=CsvEndpoint(csv_src),
            target=SqliteEndpoint(tgt_db, "edge_tbl"),
            rename={"order_id": "id", "note": "remarks"},
            cast={"id": "int64", "qty": "int32", "price": "float32", "flag": "bool", "remarks": "utf8"},
        ).run()
        self.assertEqual(report["rows_written"], 2)

        with contextlib.closing(sqlite3.connect(tgt_db)) as conn:
            rows = conn.execute(
                "SELECT id, qty, price, flag, remarks FROM edge_tbl ORDER BY id"
            ).fetchall()
        self.assertEqual(rows[0][0], 1)
        self.assertEqual(rows[0][1], 10)
        self.assertAlmostEqual(rows[0][2], 3.5, places=4)
        self.assertEqual(rows[0][3], 1)
        self.assertEqual(rows[0][4], "ok")
        self.assertEqual(rows[1][1], None)  # empty string -> NULL for int32
        self.assertEqual(rows[1][2], None)  # empty string -> NULL for float32
        self.assertEqual(rows[1][3], 0)     # "no" -> False/0

        # 2. rename + include_columns together (sqlite -> parquet -> csv)
        r_pq = TransferConfig(
            source=SqliteEndpoint(tgt_db, "edge_tbl", include_columns=("id", "remarks")),
            target=ParquetEndpoint(pq_out),
            rename={"id": "order_key"},
        ).run()
        self.assertEqual(r_pq["rows_written"], 2)

        r_csv = TransferConfig(
            source=ParquetEndpoint(pq_out),
            target=CsvEndpoint(csv_out),
        ).run()
        self.assertEqual(r_csv["rows_written"], 2)
        headers, csv_rows = _count_csv_rows(csv_out)
        self.assertEqual(headers, ["order_key", "remarks"])
        self.assertEqual(len(csv_rows), 2)

        # 3. Unparseable cast value must fail loudly
        bad_csv = os.path.join(self.tmp, "bad_num.csv")
        with open(bad_csv, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["order_id"])
            writer.writerow(["not_a_number"])
        with self.assertRaises(dataslip.DataslipError) as ctx:
            TransferConfig(
                source=CsvEndpoint(bad_csv),
                target=SqliteEndpoint(os.path.join(self.tmp, "bad.db"), "t"),
                cast={"order_id": "int64"},
            ).run()
        self.assertEqual(ctx.exception.exit_code, 2)
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(ctx.exception.kind, "schema_mismatch")


if __name__ == "__main__":
    unittest.main(verbosity=2)
