"""Smoke & integration tests for the dcs Python SDK."""

import contextlib
import os
import sqlite3
import tempfile
import unittest

import dataslip


class TestDataslipPythonSdk(unittest.TestCase):
    def test_version(self) -> None:
        self.assertTrue(isinstance(dataslip.__version__, str) and len(dataslip.__version__) > 0)

    def test_canonical_hash(self) -> None:
        h_null = dataslip.canonical_hash([None])
        h_empty = dataslip.canonical_hash([""])
        self.assertIsInstance(h_null, tuple)
        self.assertEqual(len(h_null), 2)
        self.assertNotEqual(h_null, h_empty)

        h1 = dataslip.canonical_hash(["1", "alice", "100.5"])
        h2 = dataslip.canonical_hash(["1", "alice", "100.5"])
        self.assertEqual(h1, h2)

    def test_compare_sorted_hashes(self) -> None:
        h_same = dataslip.canonical_hash(["100.0"])
        h_a = dataslip.canonical_hash(["50.0"])
        h_b = dataslip.canonical_hash(["55.0"])

        src = [
            ("1", h_same[0], h_same[1]),
            ("2", h_a[0], h_a[1]),
            ("3", h_same[0], h_same[1]),
        ]
        tgt = [
            ("1", h_same[0], h_same[1]),
            ("2", h_b[0], h_b[1]),
            ("4", h_same[0], h_same[1]),
        ]
        res = dataslip.compare_sorted_hashes(src, tgt)
        self.assertEqual(res["total_source_rows"], 3)
        self.assertEqual(res["total_target_rows"], 3)
        self.assertEqual(res["matched_rows"], 1)
        self.assertEqual(res["missing_in_target"], ["3"])
        self.assertEqual(res["missing_in_source"], ["4"])
        self.assertEqual(res["value_mismatches"], ["2"])

    def test_inspect_sqlite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_name TEXT, amount REAL)"
                )
                c.commit()
            with contextlib.closing(sqlite3.connect(tgt_db)) as c:
                c.execute(
                    "CREATE TABLE orders_tgt (id INTEGER PRIMARY KEY, CustomerName TEXT, amount REAL)"
                )
                c.commit()

            plan = dataslip.inspect_sqlite(
                src_db, tgt_db, "orders", "orders_tgt", auto_match="normalized"
            )
            matched_pairs = [(m[0], m[1]) for m in plan["matched"]]
            self.assertIn(("id", "id"), matched_pairs)
            self.assertIn(("customer_name", "CustomerName"), matched_pairs)
            self.assertIn(("amount", "amount"), matched_pairs)
            self.assertEqual(plan["unmatched_sources"], [])
            self.assertEqual(plan["unmatched_targets"], [])

    def test_inspect_sqlite_invalid_auto_match_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = os.path.join(tmp, "s.db")
            with contextlib.closing(sqlite3.connect(db)) as c:
                c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
                c.commit()
            with self.assertRaises(ValueError):
                dataslip.inspect_sqlite(db, db, "t", "t", auto_match="bogus_mode")

    def test_compare_sqlite_tables_integer_keys_past_ten(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")
            rows = [(i, f"item-{i}") for i in range(1, 16)]

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                c.executemany("INSERT INTO items VALUES (?, ?)", rows)
                c.commit()

            with contextlib.closing(sqlite3.connect(tgt_db)) as c:
                c.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                c.executemany("INSERT INTO items VALUES (?, ?)", rows)
                c.execute("UPDATE items SET name = 'changed-2' WHERE id = 2")
                c.execute("DELETE FROM items WHERE id = 10")
                c.commit()

            res = dataslip.compare_sqlite_tables(
                src_db, tgt_db, "items", "items", ["id"], ["name"]
            )
            self.assertFalse(res["short_circuited_tier1"])
            self.assertEqual(res["matched_rows"], 13)
            self.assertEqual(res["value_mismatches_count"], 1)
            self.assertEqual(res["missing_in_target_count"], 1)
            self.assertEqual(res["missing_in_source_count"], 0)
            self.assertEqual(
                res["sample_diffs"],
                [
                    {"key": "10", "kind": "missing_in_target"},
                    {"key": "2", "kind": "value_mismatch"},
                ],
            )

    def test_compare_sqlite_tables_short_circuit_and_drift(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, price REAL)"
                )
                c.executemany(
                    "INSERT INTO items VALUES (?, ?, ?)",
                    [(1, "alpha", 10.5), (2, "beta", 20.0), (3, "gamma", None)],
                )
                c.commit()

            with contextlib.closing(sqlite3.connect(tgt_db)) as c:
                c.execute(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, price REAL)"
                )
                c.executemany(
                    "INSERT INTO items VALUES (?, ?, ?)",
                    [(1, "alpha", 10.5), (2, "beta", 20.0), (3, "gamma", None)],
                )
                c.commit()

            # Identical tables should short-circuit at Tier 1 with 0 rows transferred.
            same = dataslip.compare_sqlite_tables(
                src_db, tgt_db, "items", "items", ["id"], ["name", "price"]
            )
            self.assertTrue(same["short_circuited_tier1"])
            self.assertEqual(same["rows_transferred"], 0)
            self.assertEqual(same["matched_rows"], 3)
            self.assertEqual(same["missing_in_target_count"], 0)
            self.assertEqual(same["missing_in_source_count"], 0)
            self.assertEqual(same["value_mismatches_count"], 0)
            self.assertEqual(same["sample_diffs"], [])

            # Introduce drift: mismatch on id=2, missing in target id=3, missing in source id=4.
            with contextlib.closing(sqlite3.connect(tgt_db)) as c:
                c.execute("UPDATE items SET price = 99.9 WHERE id = 2")
                c.execute("DELETE FROM items WHERE id = 3")
                c.execute("INSERT INTO items VALUES (4, 'delta', 5.0)")
                c.commit()

            diff = dataslip.compare_sqlite_tables(
                src_db, tgt_db, "items", "items", ["id"], ["name", "price"]
            )
            self.assertFalse(diff["short_circuited_tier1"])
            self.assertGreater(diff["rows_transferred"], 0)
            self.assertEqual(diff["matched_rows"], 1)
            self.assertEqual(diff["value_mismatches_count"], 1)
            self.assertEqual(diff["missing_in_target_count"], 1)
            self.assertEqual(diff["missing_in_source_count"], 1)
            self.assertEqual(
                diff["sample_diffs"],
                [
                    {"key": "2", "kind": "value_mismatch"},
                    {"key": "3", "kind": "missing_in_target"},
                    {"key": "4", "kind": "missing_in_source"},
                ],
            )

    def test_transfer_sqlite_to_parquet(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            pq_path = os.path.join(tmp, "events.parquet")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE events (id INTEGER PRIMARY KEY, label TEXT, score REAL)"
                )
                c.executemany(
                    "INSERT INTO events VALUES (?, ?, ?)",
                    [(i, f"ev-{i}", float(i) * 1.5) for i in range(1, 26)],
                )
                c.commit()

            report = dataslip.transfer_sqlite_to_parquet(
                src_db, "events", pq_path, batch_rows=10, max_arrow_memory_mb=16
            )
            self.assertEqual(report["rows_read"], 25)
            self.assertEqual(report["rows_written"], 25)
            self.assertTrue(os.path.exists(pq_path))
            self.assertGreater(os.path.getsize(pq_path), 0)

    def test_transfer_sqlite_to_sqlite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")
            ckpt_db = os.path.join(tmp, "ckpt.db")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score REAL)"
                )
                c.executemany(
                    "INSERT INTO users VALUES (?, ?, ?)",
                    [(i, f"user-{i}", float(i) * 2.0) for i in range(1, 16)],
                )
                c.commit()

            report = dataslip.transfer_sqlite_to_sqlite(
                src_db,
                tgt_db,
                "users",
                "users_copy",
                write_mode="upsert",
                create_if_missing=True,
                batch_rows=5,
                checkpoint_path=ckpt_db,
            )
            self.assertEqual(report["rows_read"], 15)
            self.assertEqual(report["rows_written"], 15)
            self.assertTrue(os.path.exists(ckpt_db))

            # Verify transferred data matches source via Tier 1 short-circuit compare.
            cmp_res = dataslip.compare_sqlite_tables(
                src_db, tgt_db, "users", "users_copy", ["id"], ["name", "score"]
            )
            self.assertTrue(cmp_res["short_circuited_tier1"])
            self.assertEqual(cmp_res["matched_rows"], 15)
            self.assertEqual(cmp_res["missing_in_target_count"], 0)
            self.assertEqual(cmp_res["missing_in_source_count"], 0)
            self.assertEqual(cmp_res["value_mismatches_count"], 0)

    def test_compare_sqlite_tables_tier1_short_circuit_large_table(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")
            rows = [
                (i, f"row-{i}", None if i % 10 == 0 else float(i) * 0.25)
                for i in range(1, 501)
            ]

            for db in (src_db, tgt_db):
                with contextlib.closing(sqlite3.connect(db)) as c:
                    c.execute(
                        "CREATE TABLE metrics (id INTEGER PRIMARY KEY, label TEXT, val REAL)"
                    )
                    c.executemany("INSERT INTO metrics VALUES (?, ?, ?)", rows)
                    c.commit()

            res = dataslip.compare_sqlite_tables(
                src_db, tgt_db, "metrics", "metrics", ["id"], ["label", "val"]
            )
            self.assertTrue(res["short_circuited_tier1"])
            self.assertEqual(res["rows_transferred"], 0)
            self.assertEqual(res["total_source_rows"], 500)
            self.assertEqual(res["total_target_rows"], 500)
            self.assertEqual(res["matched_rows"], 500)
            self.assertEqual(res["sample_diffs"], [])

    def test_shared_runtime_repeated_calls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")
            pq_path = os.path.join(tmp, "out.parquet")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE records (id INTEGER PRIMARY KEY, name TEXT, score REAL)"
                )
                c.executemany(
                    "INSERT INTO records VALUES (?, ?, ?)",
                    [(i, f"rec-{i}", float(i)) for i in range(1, 11)],
                )
                c.commit()

            # Run repeated async/blocking calls across the shared OnceLock Tokio runtime.
            for _ in range(3):
                t_res = dataslip.transfer_sqlite_to_sqlite(
                    src_db,
                    tgt_db,
                    "records",
                    "records_copy",
                    write_mode="upsert",
                    create_if_missing=True,
                    batch_rows=4,
                )
                self.assertEqual(t_res["rows_written"], 10)

                plan = dataslip.inspect_sqlite(src_db, tgt_db, "records", "records_copy")
                self.assertEqual(len(plan["matched"]), 3)

                p_res = dataslip.transfer_sqlite_to_parquet(
                    src_db, "records", pq_path, batch_rows=5, max_arrow_memory_mb=16
                )
                self.assertEqual(p_res["rows_written"], 10)

                c_res = dataslip.compare_sqlite_tables(
                    src_db, tgt_db, "records", "records_copy", ["id"], ["name", "score"]
                )
                self.assertTrue(c_res["short_circuited_tier1"])
                self.assertEqual(c_res["matched_rows"], 10)

    def test_universal_transfer_uri_shorthand_chain(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            csv_path = os.path.join(tmp, "orders.csv")
            ndjson_path = os.path.join(tmp, "orders.ndjson")
            pq_path = os.path.join(tmp, "orders.parquet")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, amount REAL)"
                )
                c.executemany(
                    "INSERT INTO orders VALUES (?, ?, ?)",
                    [(i, f"cust-{i}", float(i) * 10.5) for i in range(1, 13)],
                )
                c.commit()

            # sqlite:// shorthand -> csv
            r1 = dataslip.transfer(f"sqlite:///{src_db}#orders", csv_path, mode="truncate_load")
            self.assertEqual(r1["rows_written"], 12)
            self.assertEqual(r1["status"], "Succeeded")
            self.assertTrue(os.path.exists(csv_path))

            # csv -> ndjson (auto-detected by extension)
            r2 = dataslip.transfer(csv_path, ndjson_path)
            self.assertEqual(r2["rows_written"], 12)
            self.assertTrue(os.path.exists(ndjson_path))

            # ndjson -> parquet with query-param compression
            r3 = dataslip.transfer(ndjson_path, f"{pq_path}?compression=snappy", limit=5)
            self.assertEqual(r3["rows_written"], 5)
            self.assertTrue(os.path.exists(pq_path))

    def test_universal_transfer_helpers_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            tgt_db = os.path.join(tmp, "tgt.db")
            pq_path = os.path.join(tmp, "subset.parquet")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, amount REAL)"
                )
                c.executemany(
                    "INSERT INTO orders VALUES (?, ?, ?)",
                    [(i, f"cust-{i}", float(i) * 3.0) for i in range(1, 9)],
                )
                c.commit()

            # Helper constructors + include_columns + dry_run
            dry = dataslip.transfer(
                dataslip.sqlite(src_db, "orders", include_columns=["id", "amount"]),
                dataslip.parquet(pq_path, compression="zstd"),
                dry_run=True,
            )
            self.assertEqual(dry["status"], "Succeeded")
            self.assertEqual(dry["rows_written"], 0)

            # Real transfer via helpers into SQLite target
            res = dataslip.transfer(
                dataslip.sqlite(src_db, "orders"),
                dataslip.sqlite(tgt_db, "orders_copy"),
                mode="upsert",
                batch_rows=4,
            )
            self.assertEqual(res["rows_written"], 8)

            # Verify postgres helper builds expected dict without secrets
            pg = dataslip.postgres("MY_PG_URL", "public.orders", include_columns=["id"])
            self.assertEqual(pg["connector"], "postgres")
            self.assertEqual(pg["uri_env"], "MY_PG_URL")
            self.assertEqual(pg["schema"], "public")
            self.assertEqual(pg["table"], "orders")

            # Validation errors
            with self.assertRaises(ValueError):
                dataslip.transfer(f"sqlite:///{src_db}", pq_path)  # missing #table
            with self.assertRaises(ValueError):
                dataslip.transfer("env://MISSING_TABLE_ENV", pq_path)  # missing #table
            with self.assertRaises(ValueError):
                dataslip.transfer("data.unknownext", pq_path)
            with self.assertRaises(ValueError):
                dataslip.parquet(pq_path, compression="gzip")

    def test_typed_transfer_config_dataclass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_db = os.path.join(tmp, "src.db")
            pq_path = os.path.join(tmp, "typed.parquet")

            with contextlib.closing(sqlite3.connect(src_db)) as c:
                c.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                c.executemany(
                    "INSERT INTO items VALUES (?, ?)",
                    [(i, f"item-{i}") for i in range(1, 7)],
                )
                c.commit()

            cfg = dataslip.TransferConfig(
                source=dataslip.SqliteEndpoint(src_db, "items"),
                target=dataslip.ParquetEndpoint(pq_path, compression="zstd"),
                mode="truncate_load",
                batch_rows=3,
                max_arrow_memory_mb=32,
            )
            res = cfg.run()
            self.assertEqual(res["status"], "Succeeded")
            self.assertEqual(res["rows_written"], 6)
            self.assertTrue(os.path.exists(pq_path))

            auto_pq = os.path.join(tmp, "auto.parquet")
            auto_res = dataslip.TransferConfig(
                source=dataslip.SqliteEndpoint(src_db, "items"),
                target=dataslip.ParquetEndpoint(auto_pq, compression="snappy"),
                auto=True,
            ).run()
            self.assertEqual(auto_res["status"], "Succeeded")
            self.assertEqual(auto_res["rows_written"], 6)
            self.assertTrue(os.path.exists(auto_pq))


if __name__ == "__main__":
    unittest.main(verbosity=2)
