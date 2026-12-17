"""End-to-end DuckDB tests of the compiled subprocess and its native files."""

import datetime as dt
import json
import os
import tempfile
import unittest
import zlib
import struct
from pathlib import Path

import duckdb

from fixtures import I32_NULL, I64_NULL, col, generate, names, pack, page, splay

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "build/fixtures"


class Worker(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.chdir(ROOT)
        generate(DATA)
        config_dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(config_dir.cleanup)
        cls.config = {"extension_repository_directory": config_dir.name}
        cls.db = duckdb.connect(config=cls.config)
        cls.addClassCleanup(cls.db.close)
        cls.db.execute("""
          SET allow_extension_repositories = 'allowed';
          CREATE EXTENSION REPOSITORY query_farm WITH PREFIX 'https://duckdb-extensions.query.farm';
          INSTALL vgi FROM query_farm;
          LOAD vgi FROM query_farm;
        """)
        cls.manifest = json.loads((ROOT / "vgi-worker.json").read_text())
        cls.db.execute(
            "ATTACH 'kdb' AS kdb (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE $database)",
            cls.manifest["attach_options"],
        )
        print(
            "DuckDB and VGI",
            cls.db.execute(
                "SELECT version(), extension_version FROM duckdb_extensions() WHERE extension_name='vgi'"
            ).fetchone(),
        )

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def query(self, sql):
        return self.db.execute(sql).fetchall()

    def test_quick_start_discovers_user_tables(self):
        root = self.tmp / "local hdb"
        root.mkdir()
        self.db.execute(
            "COPY (SELECT 42 AS id) TO ? (FORMAT 'kdb.kdb')", [str(root / "orders")]
        )
        readme = (ROOT / "README.md").read_text()
        self.assertNotIn("sample://", readme)
        setup = readme.split("```sql", 1)[1].split("```", 1)[0]
        version = json.loads((ROOT / "vcpkg.json").read_text())["version"]
        location = f"github-auto://Query-farm/vgi-kdb-files@v{version}"
        self.assertIn(location, setup)
        self.assertIn("DATABASE '/data/hdb'", setup)
        sql = setup[setup.index("ATTACH ") :].replace(location, "./build/vgi-kdb-files")
        sql = sql.replace("/data/hdb", str(root).replace("'", "''"))
        with duckdb.connect(config=self.config) as db:
            db.execute("LOAD vgi FROM query_farm")
            self.assertEqual(db.execute(sql).fetchall(), [("orders",)])
            self.assertEqual(db.execute("FROM kdb.main.orders").fetchall(), [(42,)])
            for tags in (
                "SELECT tags FROM duckdb_databases() WHERE database_name='kdb'",
                "SELECT format_tags FROM vgi_copy_formats() WHERE catalog_name='kdb'",
            ):
                self.assertNotIn("sample://", str(db.execute(tags).fetchall()))

    def test_orchard_examples(self):
        db = duckdb.connect(config=self.config)
        self.addCleanup(db.close)

        def query(sql):
            return db.execute(sql).fetchall()

        query("LOAD vgi FROM query_farm")
        query(
            "ATTACH 'kdb' AS kdb (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE 'sample://market')"
        )
        self.assertEqual(query("SHOW TABLES FROM kdb"), [("quotes",), ("trade",)])
        self.assertEqual(
            query(
                "SELECT tags['vgi.license'] FROM duckdb_databases() WHERE database_name='kdb'"
            ),
            [("Apache-2.0",)],
        )
        self.assertEqual(
            query(
                "SELECT count(comment) FROM duckdb_columns() WHERE database_name='kdb'"
            ),
            [(7,)],
        )
        with self.assertRaisesRegex(duckdb.Error, "read-only"):
            query("CREATE TABLE kdb.added (id INT)")
        with self.assertRaisesRegex(duckdb.Error, "does not support INSERT"):
            query("INSERT INTO kdb.trade VALUES ('2024-01-03', 'IBM', 1, 10)")
        with self.assertRaisesRegex(duckdb.Error, "read-only"):
            query(
                "COPY kdb.trade TO 'sample://market' (FORMAT 'kdb.kdb', table_name 'added')"
            )
        query("CREATE TEMP TABLE trades AS FROM kdb.main.trade LIMIT 0")
        self.assertEqual(
            query(
                "COPY trades FROM 'sample://market' (FORMAT 'kdb.kdb', table_name 'trade')"
            ),
            [(6,)],
        )
        self.assertEqual(query("SELECT count(*), sum(size) FROM trades"), [(6, 35)])
        self.assertEqual(
            query("SELECT count(*) FROM kdb.main.kdb('sample://quotes')"), [(3,)]
        )
        self.assertEqual(
            query("SELECT count(*) FROM kdb.main.kdb('sample://market','trade')"),
            [(6,)],
        )
        # Exercise exactly the queries published through VGI discovery.
        queries = json.loads(
            query(
                "SELECT tags['vgi.executable_examples'] FROM duckdb_databases() "
                "WHERE database_name = 'kdb'"
            )[0][0]
        )
        expected = [
            [("IBM", 20), ("MSFT", 10), ("ORCL", 5)],
            [("IBM", 1296.0), ("MSFT", 1116.0), ("ORCL", 525.0)],
            [("MSFT", 0.5)],
            [("IBM", 162.0, 162.0), ("MSFT", 372.0, 372.0), ("ORCL", 105.0, 105.0)],
        ]
        self.assertEqual([query(q["sql"]) for q in queries], expected)
        self.assertEqual(
            query(
                "SELECT DISTINCT function_name FROM duckdb_functions() WHERE database_name='kdb'"
            ),
            [("kdb",)],
        )
        self.assertEqual(
            query(
                "SELECT DISTINCT format_name, direction FROM vgi_copy_formats() WHERE catalog_name='kdb'"
            ),
            [("kdb.kdb", "both")],
        )

    def test_copy_from(self):
        self.query(
            "CREATE TEMP TABLE imported (day DATE, ticker VARCHAR, qty INTEGER, px DOUBLE)"
        )
        self.addCleanup(self.query, "DROP TABLE imported")
        self.assertEqual(
            self.query(
                "COPY imported FROM 'build/fixtures' (FORMAT 'kdb.kdb', table_name 'trade')"
            ),
            [(6,)],
        )
        self.assertEqual(
            self.query("FROM imported ORDER BY ALL"),
            self.query("FROM kdb.main.trade ORDER BY ALL"),
        )
        # Round trip a compressed partitioned table with a shared symbol domain.
        dest = self.tmp / "hdb"
        self.query(f"""COPY (SELECT day AS date, ticker, qty, px FROM imported) TO '{dest}'
                   (FORMAT 'kdb.kdb', table_name 'ticks', partition_column 'date',
                    symbol_columns 'ticker', compression_method 'zstd')""")
        self.assertEqual(
            self.query(
                f"COPY imported FROM '{dest}' (FORMAT 'kdb.kdb', table_name 'ticks')"
            ),
            [(6,)],
        )
        self.assertEqual(
            self.query("SELECT count(*), sum(qty), count(ticker) FROM imported"),
            [(12, 54, 10)],
        )

    def test_copy_from_serialized_and_empty(self):
        self.query(
            "CREATE TEMP TABLE keyed_import (i BIGINT, symbol VARCHAR, xs INTEGER[])"
        )
        self.addCleanup(self.query, "DROP TABLE keyed_import")
        self.assertEqual(
            self.query(
                "COPY keyed_import FROM 'build/fixtures/keyed' (FORMAT 'kdb.kdb')"
            ),
            [(2,)],
        )
        self.assertEqual(
            self.query("FROM keyed_import ORDER BY i"),
            [(1, "IBM", [3, None]), (2, None, [])],
        )
        self.query("CREATE TEMP TABLE numbers_import (n BIGINT)")
        self.addCleanup(self.query, "DROP TABLE numbers_import")
        for table, count in [("empty", 0), ("many", 20001)]:
            self.assertEqual(
                self.query(
                    f"COPY numbers_import FROM 'build/fixtures/{table}' (FORMAT 'kdb.kdb')"
                ),
                [(count,)],
            )
        self.assertEqual(
            self.query("SELECT count(*), sum(n) FROM numbers_import"),
            [(20001, 200010000)],
        )

    def test_copy_from_failures_no_partial_insert(self):
        self.query("CREATE TEMP TABLE narrow_import (n SMALLINT)")
        self.addCleanup(self.query, "DROP TABLE narrow_import")
        self.query("INSERT INTO narrow_import VALUES (42)")
        splay(self.tmp / "overflow", n=col(7, "q", [7] * 9000 + [100000]))
        for source, opts, error in [
            (self.tmp / "overflow", "", "range"),
            (DATA / "keyed", "", "column count mismatch"),
            (DATA, ", table_name 'missing'", "table not found"),
            (DATA, ", table_name '../keyed'", "invalid"),
            (DATA / "many", ", on_exists 'append'", "only valid for COPY TO"),
        ]:
            with (
                self.subTest(source=source, opts=opts),
                self.assertRaisesRegex(duckdb.Error, error),
            ):
                self.query(
                    f"COPY narrow_import FROM '{source}' (FORMAT 'kdb.kdb'{opts})"
                )
        self.assertEqual(self.query("FROM narrow_import"), [(42,)])

    def test_copy_from_committed_files_and_target_rollback(self):
        self.attach_market()
        self.query("CREATE TABLE market.t (n INTEGER)")
        self.query("INSERT INTO market.t VALUES (10)")
        self.query("CREATE TEMP TABLE tx_import (n INTEGER)")
        self.addCleanup(self.query, "DROP TABLE tx_import")
        copy = f"COPY tx_import FROM '{self.tmp}' (FORMAT 'market.kdb', table_name 't')"
        self.query("BEGIN")
        try:
            self.query("INSERT INTO market.t VALUES (15)")
            self.assertEqual(self.query("SELECT sum(n) FROM market.t"), [(25,)])
            # The VGI COPY binder supplies no source transaction ID. Only rows
            # published in the source files are visible to a file import.
            self.assertEqual(self.query(copy), [(1,)])
            self.assertEqual(self.query("FROM tx_import"), [(10,)])
        finally:
            self.query("ROLLBACK")
        self.assertEqual(self.query("FROM tx_import"), [])

    def test_copy_from_read_limits(self):
        self.query(
            "ATTACH 'kdb' AS limited_copy (TYPE vgi, LOCATION './build/vgi-kdb-files --max-rows-to-read 10000')"
        )
        self.addCleanup(self.query, "DETACH limited_copy")
        self.query("CREATE TEMP TABLE limited_import (i BIGINT)")
        self.addCleanup(self.query, "DROP TABLE limited_import")
        with self.assertRaisesRegex(duckdb.Error, "exceeds max_rows_to_read"):
            self.query(
                "COPY limited_import FROM 'build/fixtures/many' (FORMAT 'limited_copy.kdb')"
            )
        self.assertEqual(self.query("FROM limited_import"), [])

    def test_discovery(self):
        self.query(
            "ATTACH 'kdb' AS market (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE 'build/fixtures')"
        )
        try:
            self.assertEqual(
                self.query("SELECT sum(size) FROM market.main.trade WHERE sym='IBM'"),
                [(12,)],
            )
            self.assertEqual(
                self.query("SELECT id FROM market.main.keyed WHERE sym IS NULL"), [(2,)]
            )
            self.assertEqual(
                self.query("SELECT count(*) FROM market.main.many"), [(20001,)]
            )
        finally:
            self.query("DETACH market")

    def attach_market(self, options=""):
        location = f"./build/vgi-kdb-files {options}".strip()
        self.db.execute(
            "ATTACH 'kdb' AS market (TYPE vgi, LOCATION ?, DATABASE ?)",
            [location, str(self.tmp)],
        )
        self.addCleanup(self.query, "DETACH market")

    def test_attach_isolation(self):
        # One executable, two independent attachment settings, including a path
        # that would be split into multiple arguments on a command line.
        other = self.tmp / "other trader's files"
        for day in range(1, 6):
            part = f"2024.01.{day:02d}/ticks"
            splay(self.tmp / part, id=col(6, "i", [day]))
            splay(other / part, id=col(6, "i", [day * 10]))
        self.attach_market()
        self.db.execute(
            "ATTACH 'kdb' AS second_db (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE ?)",
            [str(other)],
        )
        self.addCleanup(self.query, "DETACH second_db")
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")
        self.assert_scan_plan("SELECT sum(id) FROM market.ticks", [(15,)], 5)
        self.assert_scan_plan("SELECT sum(id) FROM second_db.ticks", [(150,)], 5)
        self.query("CREATE TABLE second_db.orders (id INT)")
        self.query("INSERT INTO second_db.orders VALUES (99)")
        self.assertTrue((other / "orders" / ".d").is_file())
        self.assertFalse((self.tmp / "orders").exists())
        self.query("BEGIN")
        self.query("INSERT INTO market.ticks VALUES ('2024-01-06',6)")
        self.assertEqual(self.query("SELECT sum(id) FROM market.ticks"), [(21,)])
        self.query("ROLLBACK")
        self.assert_scan_plan("SELECT sum(id) FROM market.ticks", [(15,)], 5)
        self.assertEqual(self.query("SELECT * FROM second_db.orders"), [(99,)])

    def test_attach_without_database(self):
        self.query("ATTACH 'kdb' AS files (TYPE vgi, LOCATION './build/vgi-kdb-files')")
        self.addCleanup(self.query, "DETACH files")
        self.assertEqual(self.query("SHOW TABLES FROM files"), [])
        self.assertEqual(
            self.query("SELECT count(*) FROM files.main.kdb('build/fixtures/many')"),
            [(20001,)],
        )
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")
        self.assert_scan_plan(
            "SELECT sum(size) FROM files.main.kdb('build/fixtures','trade')",
            [(27,)],
            2,
            function="kdb",
        )

    def test_attach_defaults(self):
        for day in range(1, 4):
            splay(self.tmp / f"2024.01.{day:02d}/ticks", id=col(6, "i", [day]))
        legacy = "./build/vgi-kdb-files --database build/fixtures"
        self.db.execute("ATTACH 'kdb' AS legacy (TYPE vgi, LOCATION ?)", [legacy])
        self.addCleanup(self.query, "DETACH legacy")
        self.db.execute(
            "ATTACH 'kdb' AS overrides (TYPE vgi, LOCATION ?, DATABASE ?)",
            [legacy, str(self.tmp)],
        )
        self.addCleanup(self.query, "DETACH overrides")
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")
        self.assert_scan_plan("SELECT sum(size) FROM legacy.trade", [(27,)], 2)
        self.assert_scan_plan("SELECT sum(id) FROM overrides.ticks", [(6,)], 3)

    def test_invalid_attach_options(self):
        for options, error in [
            ("DATABASE ''", "empty kdb path"),
            (f"DATABASE '{self.tmp / 'missing'}'", "existing directory"),
            ("DATABASE 'README.md'", "existing directory"),
        ]:
            with (
                self.subTest(options=options),
                self.assertRaisesRegex(duckdb.Error, error),
            ):
                self.query(
                    f"ATTACH 'kdb' AS invalid_db (TYPE vgi, LOCATION './build/vgi-kdb-files', {options})"
                )

    def test_interrupted_publication(self):
        tx = self.tmp / ".vgi-kdb-tx-61"
        tx.mkdir()
        marker = tx / "publishing"
        marker.write_bytes(struct.pack("<q", 1))
        with self.assertRaisesRegex(duckdb.Error, "interrupted kdb publication"):
            self.attach_market()
        self.assertEqual(marker.read_bytes(), struct.pack("<q", 1))

    def test_writable_catalog(self):
        self.attach_market()
        self.assertEqual(self.query("show tables from market"), [])
        self.query("create table market.names (id bigint, label varchar, xs integer[])")
        self.query("create table if not exists market.names (ignored int)")
        self.assertEqual(
            self.query(
                "insert into market.names values (1,'a',[1,NULL,3]), (2,'',[]) returning *"
            ),
            [(1, "a", [1, None, 3]), (2, "", [])],
        )
        self.assertEqual(
            self.query("""
            create table market.prices as select i as id, i*1.25::double as price
            from range(20001) t(i)
        """),
            [(20001,)],
        )
        self.assertEqual(
            self.query(
                "insert into market.prices select * from market.prices where id<=2"
            ),
            [(3,)],
        )
        self.assertEqual(
            self.query("show tables from market"), [("names",), ("prices",)]
        )
        self.query("detach market")
        self.db.execute(
            "ATTACH 'kdb' AS market (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE ?)",
            [str(self.tmp)],
        )
        self.assertEqual(self.query("select count(*) from market.prices"), [(20004,)])
        self.assertEqual(
            self.query("""
            select label, xs, sum(price) from market.prices join market.names using(id)
            group by label,xs order by label"""),
            [("", [], 5.0), ("a", [1, None, 3], 2.5)],
        )
        self.assertEqual(
            self.query(f"select count(*) from kdb.main.kdb('{self.tmp}/prices')"),
            [(20004,)],
        )

    def test_catalog_rollback(self):
        self.attach_market("--symbol-column sym")
        self.query("create table market.t (id int, sym varchar)")
        self.query("insert into market.t values (1, 'A')")
        before = self.snapshot()
        self.query("begin")
        try:
            self.query("insert into market.t values (2,'B')")
            self.query("create table market.other as select * from market.t")
            self.assertEqual(
                self.query("from market.other order by id"), [(1, "A"), (2, "B")]
            )
            self.assertEqual(
                self.query(f"from kdb.main.kdb('{self.tmp}', 't')"), [(1, "A")]
            )
        finally:
            self.query("rollback")
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.query("show tables from market"), [("t",)])
        self.assertEqual(self.query("from market.t"), [(1, "A")])
        with self.assertRaisesRegex(duckdb.Error, "reserved"):
            self.query("""insert into market.t select
                case when i=9000 then -2147483648 else i end, 'C' from range(10000) t(i)""")
        self.assertEqual(self.snapshot(), before)

    def snapshot(self):
        return {
            p.relative_to(self.tmp): p.read_bytes() if p.is_file() else None
            for p in self.tmp.rglob("*")
        }

    def test_create_partitioned_catalog(self):
        self.attach_market(
            "--partition-column date --symbol-column sym --compression lz4"
        )
        self.query("create table market.trade(date date, sym varchar, size bigint)")
        self.assertEqual(self.query("from market.trade"), [])
        self.query("begin")
        try:
            self.query(
                """insert into market.trade values ('2024-01-01','IBM',10), ('2024-01-02','MSFT',2)"""
            )
            self.query("create table market.quotes as select * from market.trade")
            self.query(
                """insert into market.trade values ('2024-01-01','IBM',20), ('2024-01-03',NULL,5)"""
            )
            self.query("""insert into market.quotes values ('2024-01-02','ORCL',40)""")
            self.assertEqual(self.query("select sum(size) from market.trade"), [(37,)])
            self.assertEqual(self.query("select sum(size) from market.quotes"), [(52,)])
            self.query("commit")
        except Exception:
            self.query("rollback")
            raise
        self.assertEqual(
            (self.tmp / "sym").read_bytes(),
            b"\xff\x01" + names(["IBM", "MSFT", "ORCL"], 0),
        )
        day = self.tmp / "2024.01.01/trade"
        self.assertFalse((day / "date").exists())
        self.assertEqual((day / "size").read_bytes()[:8], b"kxzipped")
        self.assertEqual(
            self.query(
                f"select sum(size) from kdb.main.kdb('{self.tmp}','trade') where sym='IBM'"
            ),
            [(30,)],
        )
        self.query("detach market")
        self.db.execute(
            "ATTACH 'kdb' AS market (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE ?)",
            [str(self.tmp)],
        )
        self.query(
            "insert into market.trade values ('2024-01-03','ORCL',10), ('2024-01-04','NEW',3)"
        )
        self.assertEqual(self.query("select sum(size) from market.trade"), [(50,)])
        self.assertEqual(
            self.query("select sum(size) from market.quotes where sym='ORCL'"), [(40,)]
        )
        before = self.snapshot()
        with self.assertRaisesRegex(duckdb.Error, "valid non-null symbols"):
            self.query(
                """insert into market.trade values ('2024-01-01','AA',1),('2024-01-05','',4)"""
            )
        self.assertEqual(self.snapshot(), before)

    def test_segmented_inserts(self):
        for name, value in [("west", 1), ("east", 2)]:
            splay(self.tmp / name / "2000.01.01/trade", id=col(6, "i", [value]))
        (self.tmp / "par.txt").write_text("west\neast\n")
        self.attach_market()
        self.query("""insert into market.trade values ('2000-01-01',3),('2000-01-02',4),
                    ('2000-01-03',5),('1999-12-31',6)""")
        self.assertEqual(
            self.query("select count(*), sum(id) from market.trade"), [(6, 21)]
        )
        for name, date, ids in [
            ("east", "2000.01.01", [2, 3]),
            ("west", "2000.01.01", [1]),
            ("east", "2000.01.02", [4]),
            ("west", "2000.01.03", [5]),
            ("east", "1999.12.31", [6]),
        ]:
            data = (self.tmp / name / date / "trade/id").read_bytes()
            self.assertEqual(data[16:], pack("i" * len(ids), *ids))

    def test_rejected_catalog_operations(self):
        generate(self.tmp)
        self.attach_market()
        before = self.snapshot()
        for sql in [
            "create table market.empty (id int)",
            "create or replace table market.empty (v int)",
            "create table market.bad (v int primary key)",
            "create table market.bad (v decimal(10,2))",
            "create table market.sym (v int)",
            'create table market."../bad" (v int)',
            "insert into market.keyed values (8,'X',[])",
            "insert into market.trade values ('2024-01-01','IBM',10,2.5)",
            "delete from market.many",
            "update market.many set id=0",
        ]:
            with self.subTest(sql), self.assertRaises(duckdb.Error):
                self.query(sql)
            self.assertEqual(self.snapshot(), before)

    def test_concurrent_catalog_commits(self):
        self.attach_market()
        other = self.db.cursor()
        self.addCleanup(other.close)
        self.query("create table market.t (id int)")
        self.query("begin")
        self.query("insert into market.t values (1)")
        self.assertEqual(
            other.execute("select count(*) from market.t").fetchone(), (0,)
        )
        other.execute("insert into market.t values (2)")
        with self.assertRaisesRegex(duckdb.Error, "conflicting kdb write"):
            self.query("commit")
        self.assertEqual(self.query("from market.t"), [(2,)])
        self.assertFalse(list(self.tmp.glob(".vgi-kdb-tx-*")))

    def test_compression_settings_and_inheritance(self):
        dest = self.tmp / "t"
        self.query(f"""copy (select i as id, 'abc' as label from range(3) t(i))
            to '{dest}' (format 'kdb.kdb',compression_method 'gzip',
            compression_level 8, compression_block_size 4096)""")
        self.attach_market()
        self.query("insert into market.t select i, 'abc' from range(3,19000) t(i)")
        self.assertEqual(
            self.query("select count(*),sum(id),min(label) from market.t"),
            [(19000, 19000 * 18999 // 2, "abc")],
        )
        for name in ["id", "label", "label#"]:
            data = (dest / name).read_bytes()
            n = struct.unpack_from("<Q", data, -8)[0]
            codec, level = struct.unpack_from("<BB", data, -36 - n * 8)
            self.assertEqual((codec, level), (2, 8))
            self.assertEqual(struct.unpack_from("<Q", data, -16 - n * 8)[0], 4096)
        for option in ["compression_level 10", "compression_block_size 7000"]:
            with self.assertRaisesRegex(duckdb.Error, "compression_"):
                self.query(
                    f"copy (select 1 as x) to '{self.tmp}/bad' (format 'kdb.kdb', compression_method 'gzip', {option})"
                )
            self.assertFalse((self.tmp / "bad").exists())

    def test_ordered_appends(self):
        self.attach_market(
            "--partition-column date --symbol-column sym --order-by trade=sym,ts"
        )
        self.query("create table market.trade(date date,ts bigint, sym varchar)")
        self.query("""insert into market.trade values ('2001-01-01',4,'AA'),
                ('2001-01-01',5,'AA'), ('2001-01-01',1,'BB'), ('2001-01-02',0,'AA')""")
        self.assertEqual((self.tmp / "2001.01.01/trade/sym").read_bytes()[4083], 1)
        self.assertEqual((self.tmp / "2001.01.01/trade/ts").read_bytes()[3], 0)
        before = self.snapshot()
        for rows in [
            "(0,'BB')",
            "(6,'AB')",
            "(2,'BB'),(0,'BB')",
            "(2,'CC'),(3,'AA')",
        ]:
            with self.subTest(rows), self.assertRaisesRegex(duckdb.Error, "sort order"):
                self.query(
                    f"insert into market.trade select date '2001-01-01',* from (values {rows})"
                )
            self.assertEqual(self.snapshot(), before)
        self.query(
            "insert into market.trade values ('2001-01-01',2,'BB'), ('2001-01-01',1,'BB')"
        )
        self.assertEqual(
            self.query("select ts from market.trade where sym='BB'"), [(1,), (1,), (2,)]
        )

    def test_nested_arrays_and_defaults(self):
        self.attach_market("--symbol-column tags --compression zstd")
        self.query("""create table market.docs (id integer default 42, scores int[][], tags varchar[],
                    labels varchar[], matrix double[][][], label varchar default 'new')""")
        self.query(
            "insert into market.docs(scores,tags,labels,matrix) values ([],[],[],[])"
        )
        self.query("detach market")
        self.db.execute(
            "ATTACH 'kdb' AS market (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE ?)",
            [str(self.tmp)],
        )
        self.query("""insert into market.docs(scores,tags,labels,matrix) values
             ([[1,2],[],[null]],['hello','bye',null],['hello',''],[[[1.5],[]],[]])""")
        self.assertEqual(
            self.query("from market.docs"),
            [
                (42, [], [], [], [], "new"),
                (
                    42,
                    [[1, 2], [], [None]],
                    ["hello", "bye", None],
                    ["hello", ""],
                    [[[1.5], []], []],
                    "new",
                ),
            ],
        )
        self.assertEqual((self.tmp / "docs/tags##").read_bytes()[8:], b"hello\0bye\0\0")
        self.assertFalse((self.tmp / "docs/labels##").exists())
        self.query(
            "create table market.more as select scores, labels, matrix from market.docs"
        )
        self.assertEqual(
            self.query("from market.more"),
            self.query("select scores,labels,matrix from market.docs"),
        )
        self.query(f"""copy (select [['a'],[],['b','c']] as strings, [[1],[2,3]] as ints)
                      to '{self.tmp}/copied' (format 'kdb.kdb')""")
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{self.tmp}/copied')"),
            [([["a"], [], ["b", "c"]], [[1], [2, 3]])],
        )

    def test_read_limits_and_prefilter(self):
        t = self.tmp / "t"
        splay(t, id=col(6, "i", [0, 1, 2, 3]), bad=col(1, "B", [1, 2, 0, 2]))
        self.assertEqual(
            self.query(f"select bad from kdb.main.kdb('{t}') where id in (0,2)"),
            [(True,), (False,)],
        )
        self.assertEqual(
            self.query(f"select bad from kdb.main.kdb('{t}') where id<0"), []
        )
        for option in ["max_rows_to_read", "max_bytes_to_read"]:
            with self.assertRaisesRegex(duckdb.Error, option):
                self.query(f"select id from kdb.main.kdb('{t}',{option}:=2)")
        self.assertEqual(
            self.query(f"select id from kdb.main.kdb('{t}',max_block_size:=1)"),
            [(i,) for i in range(4)],
        )
        splay(t, items=page(77, 1) + pack("q", 1 << 56) * 100)
        (t / "items#").write_bytes(page(4) + pack("BB", 137, 90) + b"A" * 90)
        with self.assertRaisesRegex(duckdb.Error, "max_repeated_objects_size"):
            self.query(f"from kdb.main.kdb('{t}',max_repeated_objects_size:=100)")
        for opt in [
            "max_repeated_objects_size:=0",
            "max_repeated_objects_size:=1,max_block_size:=20",
        ]:
            self.assertEqual(
                self.query(f"select sum(length(items)) from kdb.main.kdb('{t}',{opt})"),
                [(9000,)],
            )

    def test_numeric_widening(self):
        p = self.tmp / "numbers"
        self.query(f"""copy (select -128::smallint as s, (-128)::tinyint as i,
             65535::usmallint as us, 4294967295::uinteger as ui, 9223372036854775807::ubigint as ub)
             to '{p}' (format 'kdb.kdb')""")
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{p}')"),
            [(-128, -128, 65535, 4294967295, 9223372036854775807)],
        )
        with self.assertRaisesRegex(duckdb.Error, "exceeds kdb long"):
            self.query(
                f"copy (select 9223372036854775808::ubigint as x) to '{self.tmp}/bad' (format 'kdb.kdb')"
            )

    def test_copy_into_existing_database(self):
        db = self.tmp / "db"
        db.mkdir()
        (db / "app.q").write_text("/ example")
        fmt = "format 'kdb.kdb',table_name 'trade',partition_column 'date',symbol_columns 'sym'"
        self.query(f"""copy (select 'IBM' as sym,1 as i,date '2024-01-01' as date)
                  to '{db}' ({fmt},compression_method 'zstd')""")
        self.query(f"""copy (select date '2024-01-01'+(i%2)::integer as date,
                  'AA' as sym,i::int as i from range(5000) r(i)) to '{db}' ({fmt},on_exists 'append')""")
        self.query(f"""copy (select 'AA' as sym, 10 as shares)
               to '{db}' (format 'kdb.kdb',table_name 'quote',symbol_columns 'sym')""")
        self.assertEqual(
            self.query(
                f"select sym,count(*) from kdb.main.kdb('{db}','trade') group by sym order by sym"
            ),
            [("AA", 5000), ("IBM", 1)],
        )
        self.assertEqual(self.query(f"from kdb.main.kdb('{db}','quote')"), [("AA", 10)])
        self.assertEqual((db / "sym").read_bytes()[8:], b"IBM\0AA\0")
        self.assertEqual((db / "app.q").read_text(), "/ example")
        self.assertEqual((db / "2024.01.02/trade/i").read_bytes()[:8], b"kxzipped")
        before = self.snapshot()
        with self.assertRaises(duckdb.Error):
            self.query(
                f"copy (select 'bad' as i, 'B' as sym,date '2024-01-01' as date) to '{db}' ({fmt},on_exists 'append')"
            )
        self.assertEqual(before, self.snapshot())

    def test_copy_append_compressed_and_empty(self):
        dest = self.tmp / "data"
        dest.mkdir()
        self.query(
            f"copy (select 'first' as txt,[1,2] as xs) to '{dest}' (format 'kdb.kdb',compression_method 'q')"
        )
        self.query(
            f"copy (select 'next' as txt,[3,4] as xs) to '{dest}' (format 'kdb.kdb',on_exists 'append')"
        )
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{dest}')"),
            [("first", [1, 2]), ("next", [3, 4])],
        )
        self.assertEqual((dest / "txt#").read_bytes()[:8], b"kxzipped")
        self.assertEqual(list(self.tmp.iterdir()), [dest])

    def test_not_null(self):
        self.attach_market()
        self.query(
            "create table market.t (id int not null, value int not null default 7)"
        )
        self.query("insert into market.t(id) values(1)")
        self.assertEqual(self.query("from market.t"), [(1, 7)])
        self.assertEqual(self.query("describe market.t")[0][2], "NO")
        before = self.snapshot()
        with self.assertRaisesRegex(duckdb.Error, "NOT NULL"):
            self.query("insert into market.t values (2,8),(null,4)")
        self.assertEqual(self.snapshot(), before)

    def test_declared_columns_and_alias(self):
        t = self.tmp / "t"
        splay(t, x=col(6, "i", [1, 2]), y=col(9, "d", [1.5, 2.5]))
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{t}',columns:='y VARCHAR, x BIGINT')"),
            [("1.5", 1), ("2.5", 2)],
        )
        self.attach_market("--table prices=t --columns prices=y,x:bigint")
        self.assertEqual(self.query("show tables from market"), [("prices",), ("t",)])
        self.query("insert into market.prices values (4.5,9)")
        self.assertEqual(self.query("from market.t where x=9"), [(9, 4.5)])
        self.assertEqual(self.query("from market.prices where x=9"), [(4.5, 9)])
        with self.assertRaises(duckdb.Error):
            self.query("insert into market.prices values(5.0,4294967295)")
        self.assertEqual(self.query("select count(*) from market.t"), [(3,)])
        (t / "y").write_bytes(b"invalid")
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{t}',columns:='x')"), [(1,), (2,), (9,)]
        )
        with self.assertRaisesRegex(duckdb.Error, "missing column"):
            self.query(f"from kdb.main.kdb('{t}',columns:='missing')")

    def test_native_type_overrides(self):
        self.attach_market(
            "--native-types gid:guid,side:char,mon:month,dt:datetime,m:minute,s:second,delta:timespan"
        )
        self.query(
            "create table market.t(gid varchar, side varchar,mon date,dt timestamp_ms,m time,s time,delta bigint)"
        )
        v = (
            "00112233-4455-6677-8899-aabbccddeeff",
            "Y",
            dt.date(1999, 12, 1),
            dt.datetime(2001, 1, 1, 1, 0),
            dt.time(1, 1),
            dt.time(1, 1, 2),
            8,
        )
        self.db.execute("insert into market.t values(?,?,?,?,?,?,?)", v)
        self.assertEqual(self.query("from market.t"), [v])
        for name, code in zip(
            ["gid", "side", "mon", "dt", "m", "s", "delta"], [2, 10, 13, 15, 17, 18, 16]
        ):
            self.assertEqual((self.tmp / "t" / name).read_bytes()[2], code)
        self.assertEqual(
            (self.tmp / "t" / "gid").read_bytes()[16:],
            bytes.fromhex(v[0].replace("-", "")),
        )
        with self.assertRaisesRegex(duckdb.Error, "first day"):
            self.query("insert into market.t(mon) values('1999-12-02')")

    def test_multi_column_sort_pruning(self):
        n = 32768
        t = self.tmp / "ticks"
        splay(
            t,
            bucket=col(6, "i", [1] * (n // 2) + [2] * (n // 2), attr=1),
            ts=col(7, "q", list(range(n // 2)) * 2),
        )
        self.attach_market("--order-by ticks=bucket,ts --max-rows-to-read 16384")
        self.assertEqual(
            self.query("select ts from market.ticks where ts=5"), [(5,), (5,)]
        )
        with self.assertRaisesRegex(duckdb.Error, "max_rows_to_read"):
            self.query(
                f"select ts from market.main.kdb('{self.tmp}', 'ticks',use_kdb_sort_order:=false) where ts=5"
            )

    def test_confined_files(self):
        self.query(
            f"attach 'kdb' as confined (type vgi, location './build/vgi-kdb-files --user-files-path {self.tmp}', database '.')"
        )
        self.addCleanup(self.query, "detach confined")
        with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
            self.query("FROM confined.main.kdb('sample://quotes')")
        with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
            self.query(
                f"ATTACH 'kdb' AS bad_sample (TYPE vgi, LOCATION './build/vgi-kdb-files --user-files-path {self.tmp}', DATABASE 'sample://market')"
            )
        self.query("CREATE TEMP TABLE confined_import (x INT)")
        self.addCleanup(self.query, "DROP TABLE confined_import")
        with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
            self.query(
                "COPY confined_import FROM 'sample://quotes' (FORMAT 'confined.kdb')"
            )
        ok = self.tmp / "ok"
        self.query(f"copy (select 7 as x) to '{ok}' (format 'confined.kdb')")
        self.assertEqual(self.query(f"from confined.main.kdb('{ok}')"), [(7,)])
        self.assertEqual(self.query("from confined.main.kdb('ok')"), [(7,)])
        self.assertEqual(
            self.query("COPY confined_import FROM 'ok' (FORMAT 'confined.kdb')"), [(1,)]
        )
        with tempfile.TemporaryDirectory() as foreign:
            outside = Path(foreign)
            splay(outside / "other", x=col(6, "i", [9]))
            (self.tmp / "link").symlink_to(outside, target_is_directory=True)
            for path in (outside, self.tmp / "link", self.tmp / ".." / outside.name):
                with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
                    self.db.execute(
                        "ATTACH 'kdb' AS escaped (TYPE vgi, LOCATION ?, DATABASE ?)",
                        [
                            f"./build/vgi-kdb-files --user-files-path {self.tmp}",
                            str(path),
                        ],
                    )
                with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
                    self.query(f"from confined.main.kdb('{path}/other')")
                with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
                    self.query(
                        f"copy (select 1 x) to '{path}/new' (format 'confined.kdb')"
                    )
            self.assertFalse((outside / "new").exists())
            segments = self.tmp / "segments"
            segments.mkdir()
            (segments / "par.txt").write_text(str(outside))
            with self.assertRaisesRegex(duckdb.Error, "outside --user-files-path"):
                self.query(f"from confined.main.kdb('{segments}', 't')")

    def test_clickhouse_nulls(self):
        self.attach_market(
            "--clickhouse-nulls 1 --symbol-column sym --native-types g:guid,c:char"
        )
        self.query(
            "create table market.t(b boolean,u utinyint,i integer,x double,sym varchar,g varchar,c varchar,s varchar,tags varchar[])"
        )
        self.query(
            "insert into market.t values (NULL,NULL,-2147483648,NULL,NULL,NULL,NULL,NULL,['',NULL]), (true,7,NULL,'NaN','', '00000000-0000-0000-0000-000000000000',' ','a',[])"
        )
        self.assertEqual(
            self.query("select b,u,i,isnan(x),sym,g,c,s,tags from market.t order by u"),
            [
                (
                    False,
                    0,
                    -2147483647,
                    True,
                    "",
                    "00000000-0000-0000-0000-000000000000",
                    " ",
                    "",
                    ["", ""],
                ),
                (
                    True,
                    7,
                    None,
                    True,
                    "",
                    "00000000-0000-0000-0000-000000000000",
                    " ",
                    "a",
                    [],
                ),
            ],
        )
        splay(self.tmp / "times", t=col(19, "i", [2147483647, -100, I32_NULL]))
        self.assertEqual(
            self.query(f"from market.main.kdb('{self.tmp}/times')"),
            [(dt.time(23, 59, 59, 999000),), (dt.time(),), (None,)],
        )
        self.assertEqual(
            self.query(f"select x,sym,c from kdb.main.kdb('{self.tmp}/t')"),
            [(None, None, None)] * 2,
        )

    def test_ordered_copy(self):
        db = self.tmp / "db"
        rows = "(values ('B',1,1),('A',2,2),('A',2,3),('A',1,4)) as t(sym,id,seq)"
        self.query(f"""copy (select * from {rows}) to '{db}'
           (format 'kdb.kdb',table_name 't',symbol_columns 'sym',sort_columns 'sym, id')""")
        self.assertEqual((db / "t/sym").read_bytes()[4083], 1)
        self.assertEqual(
            self.query(f"select seq from kdb.main.kdb('{db}', 't')"),
            [(4,), (2,), (3,), (1,)],
        )
        before = self.snapshot()
        with self.assertRaisesRegex(duckdb.Error, "sort order"):
            self.query(f"""copy (select 'A' sym,10 id,5 seq) to '{db}'
                (format 'kdb.kdb',table_name 't',on_exists 'append',sort_columns 'sym,id')""")
        self.assertEqual(self.snapshot(), before)
        self.query(f"""copy (select 'C' sym,0 id,6 seq) to '{db}'
               (format 'kdb.kdb',table_name 't',on_exists 'append',sort_columns 'sym,id')""")
        self.assertEqual(
            self.query(f"select count(*) from kdb.main.kdb('{db}', 't')"), [(5,)]
        )

    def test_untyped_empty_array(self):
        dest = self.tmp / "t"
        splay(dest, x=page(77, 1) + pack("q", 0))
        (dest / "x#").write_bytes(page(4) + pack("BBBBiq", 251, 0, 77, 0, 1, 0))
        self.assertEqual(self.query(f"from kdb.main.kdb('{dest}')"), [("",)])
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{dest}',columns:='x INTEGER[]')"), [([],)]
        )
        self.query(
            f"copy (select [7,NULL,2] x) to '{dest}' (format 'kdb.kdb',on_exists 'append')"
        )
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{dest}')"), [([],), ([7, None, 2],)]
        )

    def test_standalone_symbol_domain(self):
        for name in ("first", "second"):
            self.query(f"""copy (select '{name}' as sym) to '{self.tmp}/{name}'
                (format 'kdb.kdb',symbol_columns 'sym')""")
        self.assertEqual((self.tmp / "sym").read_bytes()[8:], b"first\0second\0")
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{self.tmp}/second')"), [("second",)]
        )

    def test_list_domain_export(self):
        path = self.tmp / "t"
        self.query(f"""copy (select ['A','B','A',NULL] tags) to '{path}'
            (format 'kdb.kdb',symbol_columns 'tags')""")
        self.assertFalse((self.tmp / "sym").exists())
        self.assertEqual((path / "tags##").read_bytes()[8:], b"A\0B\0\0")
        self.assertEqual(
            (path / "tags#").read_bytes()[4096:4114], pack("BBiiii", 138, 4, 0, 1, 0, 2)
        )
        self.assertEqual(
            self.query(f"from kdb.main.kdb('{path}')"), [(["A", "B", "A", None],)]
        )

    def test_segment_across_filesystems(self):
        shared = Path(os.environ.get("VGI_KDB_TEST_VOLUME", "/dev/shm"))
        if (
            not shared.is_dir()
            or not os.access(shared, os.W_OK)
            or shared.stat().st_dev == self.tmp.stat().st_dev
        ):
            self.skipTest("needs a second writable filesystem")
        with tempfile.TemporaryDirectory(dir=shared) as segment:
            (self.tmp / "par.txt").write_text(segment)
            self.attach_market("--partition-column date")
            self.query("create table market.t(date date, v integer)")
            self.query("insert into market.t values ('2020-01-01',1)")
            self.query("insert into market.t values ('2020-01-01',2)")
            self.assertEqual(self.query("select sum(v) from market.t"), [(3,)])
            self.assertEqual(
                (Path(segment) / "2020.01.01/t/v").read_bytes()[16:], pack("ii", 1, 2)
            )

    def test_empty_partitioned_export(self):
        for empty in [False, True]:
            db = self.tmp / str(empty)
            self.query(f"""copy (select 2025::bigint as "int", 1 as x where {not empty})
                        to '{db}' (format 'kdb.kdb',table_name 't',partition_column 'int')""")
            self.assertEqual(
                self.query(f"""select "int",x from kdb.main.kdb('{db}','t')"""),
                [] if empty else [(2025, 1)],
            )
            self.query(f"""copy (select 2026::bigint as "int", 2 as x)
                        to '{db}' (format 'kdb.kdb',table_name 't',partition_column 'int',on_exists 'append')""")
            self.assertEqual(
                self.query(
                    f"""select x from kdb.main.kdb('{db}','t') where "int"=2026"""
                ),
                [(2,)],
            )

    def test_null_defaults(self):
        splay(
            self.tmp / "n",
            i=col(6, "i", [I32_NULL, -7, 8], attr=1),
            d=col(14, "i", [I32_NULL, 0, 0]),
            v=col(9, "d", [float("nan"), 1, 2]),
        )
        self.attach_market(
            "--clickhouse-nulls 1 --schema-inference-make-columns-nullable 0"
        )
        self.assertEqual(
            self.query("select i,d,isnan(v) from market.n where i=0"),
            [(0, dt.date(1970, 1, 1), True)],
        )

    def test_several_early_predicates(self):
        t = self.tmp / "t"
        splay(
            t,
            i=col(6, "i", [1, 2, 3]),
            sym=page(20, domain=b"sym") + pack("qqq", 0, 1, 99),
            v=col(7, "q", [5, 6, 7]),
        )
        (self.tmp / "sym").write_bytes(b"\xff\x01" + names(["a", "b"]))
        self.assertEqual(
            self.query(f"select v from kdb.main.kdb('{t}') where i<3 and sym='b'"),
            [(6,)],
        )
        with self.assertRaisesRegex(duckdb.Error, "symbol index"):
            self.query(f"select v from kdb.main.kdb('{t}') where i>1 and sym='b'")

    def assert_scan_plan(
        self, sql, expected, splits, pages=1, function="kdb_partition_scan"
    ):
        # Validate scheduling separately from results: a serial full scan with
        # execution-time filtering can return exactly the same rows.
        pattern = f"%scan.plan,%function_name={function}, splits={splits}, max_workers={max(1, splits)}, pages={pages}%"

        def log_count():
            return self.db.execute(
                "SELECT count(*) FROM duckdb_logs() WHERE type='VGI' AND message LIKE ?",
                [pattern],
            ).fetchone()[0]

        before = log_count()
        self.assertEqual(self.query(sql), expected)
        self.assertEqual(log_count(), before + 1, sql)

    def test_duckdb_threads(self):
        for day in range(1, 13):
            splay(self.tmp / f"2024.01.{day:02d}/ticks", id=col(6, "i", [day] * 30000))
        self.attach_market()
        previous = self.query("SELECT current_setting('threads')")[0][0]
        self.addCleanup(self.query, f"SET threads = {previous}")
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")

        def readers():
            return self.query("""
                SELECT count(*) FROM duckdb_logs()
                WHERE type='VGI' AND message LIKE
                '%table_function.init_local,%function_name=kdb_partition_scan,%'
            """)[0][0]

        # Count actual scan readers, independently of the split count. No
        # reattachment is needed when the engine changes its thread count.
        for threads in (1, 4, 2):
            self.query(f"SET threads = {threads}")
            before = readers()
            self.assert_scan_plan("SELECT sum(id) FROM market.ticks", [(2340000,)], 12)
            self.assertEqual(readers() - before, threads)
        before = readers()
        self.assert_scan_plan(
            "SELECT sum(id) FROM market.ticks WHERE date = DATE '2024-01-01'",
            [(30000,)],
            1,
        )
        self.assertEqual(readers() - before, 1)

    def test_partitioned_self_insert(self):
        # With a single reader each split starts after its predecessor. Writing
        # into the next partition must not change that split's input.
        for day in range(1, 7):
            splay(self.tmp / f"2024.01.{day:02d}/ticks", id=col(6, "i", [day]))
        self.attach_market()
        previous = self.query("SELECT current_setting('threads')")[0][0]
        self.addCleanup(self.query, f"SET threads = {previous}")
        self.query("SET threads = 1")
        self.query("BEGIN")
        try:
            self.query("INSERT INTO market.ticks VALUES ('2024-01-01', 7)")
            rows = self.query("""
                INSERT INTO market.ticks SELECT date + 1, id + 10 FROM market.ticks
                RETURNING id
            """)
            self.assertCountEqual(rows, [(i,) for i in range(11, 18)])
            self.assertEqual(
                self.query("SELECT count(*), sum(id), max(date) FROM market.ticks"),
                [(14, 126, dt.date(2024, 1, 7))],
            )
        finally:
            self.query("ROLLBACK")
        self.assertEqual(self.query("SELECT sum(id) FROM market.ticks"), [(21,)])
        self.query("SET threads = 4")
        self.assertEqual(
            self.query("INSERT INTO market.ticks SELECT * FROM market.ticks"), [(6,)]
        )
        self.assertEqual(
            self.query("SELECT id, count(*) FROM market.ticks GROUP BY id ORDER BY id"),
            [(day, 2) for day in range(1, 7)],
        )

    def test_split_plans(self):
        for i in range(1, 13):
            splay(self.tmp / f"2024.01.{i:02d}/ticks", id=col(6, "i", [i] * 20))
        self.attach_market()
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")
        self.assert_scan_plan(
            "SELECT count(*),sum(id) FROM market.ticks", [(240, 1560)], 12
        )
        self.assert_scan_plan(
            "SELECT sum(id) FROM market.ticks WHERE date = DATE '2024-01-05'",
            [(100,)],
            1,
        )
        self.assert_scan_plan(
            "SELECT sum(id) FROM market.ticks WHERE date IN (DATE '2024-01-01',DATE '2024-01-10')",
            [(220,)],
            2,
        )
        self.assert_scan_plan(
            f"SELECT count(*) FROM market.main.kdb('{self.tmp}', 'ticks') WHERE date >= DATE '2024-01-10'",
            [(60,)],
            3,
            function="kdb",
        )
        self.assert_scan_plan(
            f"SELECT count(*) FROM market.main.kdb('{self.tmp}', 'ticks') WHERE date = DATE '2020-01-01'",
            [(0,)],
            0,
            function="kdb",
        )
        self.assertEqual(
            self.plan_root(
                "SELECT id FROM market.ticks WHERE date = DATE '2024-01-14'"
            ),
            "EMPTY_RESULT",
        )
        self.query(
            "PREPARE new_ticks AS SELECT sum(id) FROM market.ticks WHERE date=DATE '2024-01-14'"
        )
        self.addCleanup(self.query, "DEALLOCATE new_ticks")
        self.assertEqual(self.query("EXECUTE new_ticks"), [(None,)])
        self.query("INSERT INTO market.ticks (date,id) VALUES ('2024-01-14',99)")
        self.assertEqual(self.query("EXECUTE new_ticks"), [(99,)])

    def test_paged_partition_plan(self):
        # One more part than a full page. Missing or duplicated rows at the
        # boundary would break the per-key counts.
        for i in range(513):
            splay(self.tmp / str(i) / "items", id=col(6, "i", [i, i]))
        self.attach_market()
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")
        self.assert_scan_plan(
            'SELECT "int",count(*),sum(id) FROM market.items GROUP BY "int" ORDER BY "int"',
            [(i, 2, 2 * i) for i in range(513)],
            513,
            2,
        )

    def test_partition_aggregate_segments(self):
        for i, segment in enumerate(("east", "west")):
            splay(self.tmp / segment / "2024.01/trade", v=col(6, "i", [i + 1] * 9001))
            splay(self.tmp / segment / "2024.02/trade", v=col(6, "i", [10 + i]))
        (self.tmp / "par.txt").write_text("east/\nwest/\n")
        # A shared budget selects the inline reader. It still supplies a
        # partition value for each batch to DuckDB's partitioned aggregate.
        self.attach_market("--max-rows-to-read 20000")
        sql = "SELECT month,count(*),sum(v) FROM market.trade GROUP BY month"
        self.assertEqual(self.plan_root(sql), "PARTITIONED_AGGREGATE")
        expected = [(dt.date(2024, 1, 1), 18002, 27003), (dt.date(2024, 2, 1), 2, 21)]
        self.assertEqual(self.query(sql + " ORDER BY month"), expected)
        self.query(
            f"ATTACH 'kdb' AS parts (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE '{self.tmp}')"
        )
        self.addCleanup(self.query, "DETACH parts")
        self.query("CALL enable_logging(level:='debug')")
        self.addCleanup(self.query, "CALL disable_logging()")
        self.assert_scan_plan(
            sql.replace("market.trade", "parts.trade") + " ORDER BY month",
            expected,
            4,
        )
        self.assert_scan_plan(
            "SELECT count(*) FROM parts.trade WHERE month=DATE '2024-01-01'",
            [(18002,)],
            2,
        )

    def test_parallel_partitions(self):
        for day in range(1, 13):
            splay(self.tmp / f"2024.01.{day:02d}" / "t", id=col(6, "i", [day] * 20))
        self.attach_market()
        self.assertEqual(
            self.query("select count(*),sum(id) from market.t"), [(240, 1560)]
        )
        self.assertEqual(
            self.query(
                "select id,count(*) from market.t where date>=date '2024-01-10' group by id order by id"
            ),
            [(10, 20), (11, 20), (12, 20)],
        )
        self.assertEqual(
            self.query(
                f"select sum(id) from market.main.kdb('{self.tmp}','t') where id=8"
            ),
            [(160,)],
        )
        with self.assertRaisesRegex(duckdb.Error, "max_rows_to_read"):
            self.query(
                f"select sum(id) from market.main.kdb('{self.tmp}','t',max_rows_to_read:=90)"
            )

    def test_reference_market_example(self):
        self.attach_market(
            "--partition-column date --symbol-column sym --compression lz4 --order-by trade_by_sym=sym,ts"
        )
        self.query(
            "create table market.trade_by_sym(date date, sym varchar, ts timestamp_ns, price double, size bigint)"
        )
        self.query("""insert into market.trade_by_sym values
              ('2024-01-02','MSFT','2024-01-02 14:31:00',110,5),
              ('2024-01-02','AAPL','2024-01-02 14:30:00.000000003',93,42),
              ('2024-01-02','AAPL','2024-01-02 14:29:59',100,2),
              ('2024-01-01','AAPL','2024-01-01 14:30:01',102,10)""")
        self.assertEqual(
            self.query("""select max(price) from market.trade_by_sym
           where date=date '2024-01-02' and sym='AAPL' and ts>=timestamp_ns '2024-01-02 14:30:00'"""),
            [(93.0,)],
        )
        self.assertEqual(
            self.query(
                "select epoch_ns(ts)%1000 from market.trade_by_sym where size=42"
            ),
            [(3,)],
        )
        self.query(
            """create table market.quote as select date,ts,sym,price - 1 as bid,price + 1 as ask from market.trade_by_sym"""
        )
        self.assertEqual(
            self.query("select count(*),sum(ask-bid) from market.quote"), [(4, 8.0)]
        )

    def test_engine(self):
        self.assertEqual(self.query("SELECT version()"), [("v2.0.1",)])

    def test_manifest(self):
        for check in self.manifest["checks"]:
            with self.subTest(check["name"]):
                rows = self.query(check["sql"])
                self.assertEqual([list(row) for row in rows], check["rows"])

    def test_every_primitive_and_nulls(self):
        types = "kdb.main.kdb('build/fixtures/types')"
        data, nulls = self.query(f"SELECT * FROM {types} ORDER BY flag DESC")
        self.assertEqual(
            data,
            (
                True,
                "00010203-0405-0607-0809-0a0b0c0d0e0f",
                0,
                -7,
                7,
                2**40,
                -3.5,
                3.25,
                "X",
                "x",
                dt.datetime(2000, 1, 1, microsecond=123456),
                dt.date(1999, 12, 1),
                dt.date(1999, 12, 31),
                dt.datetime(2000, 1, 1, 6),
                -23,
                dt.time(1, 1),
                dt.time(0, 1, 1),
                dt.time(0, 0, 1, 234000),
            ),
        )
        self.assertEqual(nulls, (False, None, 255) + (None,) * 15)
        self.assertEqual(
            self.query(f"SELECT epoch_ns(stamp) FROM {types} WHERE flag"),
            [(946684800123456789,)],
        )

    def plan_root(self, sql):
        plan = self.query(f"EXPLAIN (FORMAT JSON) {sql}")
        return json.loads(plan[0][1])[0]["name"]

    def test_catalog_column_statistics(self):
        # The extrema are in different parts. The newest part alone would
        # incorrectly rule out the largest ID. Nulls precede the sorted IDs.
        for day, ids in [(1, [21, 22, 23]), (2, [I64_NULL, I64_NULL, -4])]:
            splay(
                self.tmp / f"2025.01.0{day}/t",
                id=col(7, "q", ids, attr=1),
                ts=col(12, "q", [0, 1, 2], attr=1),
                px=col(9, "d", [0.5, 1.5, 2.5], attr=1),
                other=col(6, "i", [1, 99, 2], attr=0)
                if day == 1
                else col(6, "i", [1, 2, 3], attr=1),
            )
        self.attach_market()
        for pred in (
            "date < DATE '2025-01-01'",
            "date > DATE '2025-01-02'",
            "id < -4",
            "id > 23",
            "px > 2.5",
            "ts > TIMESTAMP_NS '2000-01-01 00:00:00.000000002'",
        ):
            with self.subTest(predicate=pred):
                self.assertEqual(
                    self.plan_root(f"SELECT id FROM market.t WHERE {pred}"),
                    "EMPTY_RESULT",
                )
        self.assertEqual(
            self.query("SELECT id FROM market.t WHERE id IN (-4,23) ORDER BY id"),
            [(-4,), (23,)],
        )
        self.assertEqual(
            self.query("SELECT count(*) FROM market.t WHERE id IS NULL"), [(2,)]
        )
        self.assertEqual(self.query("SELECT id FROM market.t WHERE other=99"), [(22,)])
        self.assertEqual(
            self.query(
                "SELECT count(*) FROM market.t WHERE ts=TIMESTAMP_NS '2000-01-01 00:00:00.000000002'"
            ),
            [(2,)],
        )

    def test_statistics_transaction_and_prepared_statement(self):
        splay(self.tmp / "2025.01.01/t", id=col(7, "q", [1, 2, 3], attr=1))
        self.attach_market("--order-by t=id")
        selects = [
            "SELECT id FROM market.t WHERE id>3",
            "SELECT id FROM market.t WHERE date>DATE '2025-01-01'",
        ]
        for i, sql in enumerate(selects):
            self.assertEqual(self.plan_root(sql), "EMPTY_RESULT")
            self.query(f"PREPARE bounds{i} AS {sql}")
            self.addCleanup(self.query, f"DEALLOCATE bounds{i}")

        def check(expected):
            for i, sql in enumerate(selects):
                self.assertEqual(self.query(f"EXECUTE bounds{i}"), expected)
                self.assertEqual(self.query(sql), expected)

        check([])
        self.query("BEGIN")
        try:
            self.query("INSERT INTO market.t (date,id) VALUES ('2025-01-02',4)")
            check([(4,)])
        finally:
            self.query("ROLLBACK")
        check([])
        self.query("INSERT INTO market.t (date,id) VALUES ('2025-01-02',5)")
        check([(5,)])

    def test_statistics_external_replacement(self):
        path = self.tmp / "t"
        splay(path, id=col(7, "q", [1, 2, 3], attr=1))
        self.attach_market()
        # The external writer does not touch .vgi-kdb-version. Prepared
        # direct file calls can retain plans, so only the catalog can fold.
        for name, source in [
            ("cat_bounds", "market.t"),
            ("path_bounds", f"kdb.main.kdb('{path}')"),
        ]:
            sql = f"SELECT id FROM {source} WHERE id=7"
            self.query(f"PREPARE {name} AS {sql}")
            self.addCleanup(self.query, f"DEALLOCATE {name}")
            self.assertEqual(self.query(f"EXECUTE {name}"), [])
        replacement = self.tmp / "replacement"
        replacement.write_bytes(col(7, "q", [5, 6, 7], attr=1))
        replacement.replace(path / "id")
        for name in ["cat_bounds", "path_bounds"]:
            self.assertEqual(self.query(f"EXECUTE {name}"), [(7,)])
        self.assertEqual(
            self.plan_root("SELECT id FROM market.t WHERE id=2"), "EMPTY_RESULT"
        )

    def test_compressed_statistics_and_opt_out(self):
        self.query(f"""COPY (SELECT i AS id FROM range(25001) r(i))
            TO '{self.tmp}/ticks' (FORMAT 'kdb.kdb',sort_columns 'id',
            compression_method 'zstd',compression_block_size 4096)""")
        self.attach_market()
        self.assertEqual(
            self.plan_root("SELECT id FROM market.ticks WHERE id>25000"), "EMPTY_RESULT"
        )
        self.assertEqual(
            self.query("SELECT id FROM market.ticks WHERE id=25000"), [(25000,)]
        )
        self.query(
            f"ATTACH 'kdb' AS no_sort (TYPE vgi, LOCATION './build/vgi-kdb-files --use-kdb-sort-order 0', DATABASE '{self.tmp}')"
        )
        self.addCleanup(self.query, "DETACH no_sort")
        self.assertNotEqual(
            self.plan_root("SELECT id FROM no_sort.ticks WHERE id>25000"),
            "EMPTY_RESULT",
        )

    def test_file_cardinality(self):
        def estimate(source):
            plan = self.query(f"EXPLAIN (FORMAT JSON) SELECT id FROM {source}")
            scan = json.loads(plan[0][1])[0]
            if scan["name"] == "UNION":
                # Filtered VGI catalog planning wraps its single function branch.
                self.assertEqual(len(scan["children"]), 1)
                scan = scan["children"][0]
            return int(scan["extra_info"]["Estimated Cardinality"])

        for day, n in [(1, 10000), (2, 10001)]:
            splay(self.tmp / f"2025.01.0{day}/t", id=col(7, "q", range(n)))
        self.attach_market()
        self.assertEqual(estimate("market.t"), 20001)
        self.assertEqual(estimate(f"kdb.main.kdb('{self.tmp}', 't')"), 20001)
        self.assertEqual(estimate(f"kdb.main.kdb('{self.tmp}/2025.01.01/t')"), 10000)
        self.query("INSERT INTO market.t (date,id) VALUES ('2025-01-03', 42)")
        self.assertEqual(estimate("market.t"), 20002)

    def test_projection_and_filters(self):
        trades = "kdb.main.kdb('build/fixtures','trade')"
        self.assertEqual(
            self.query(f"""
          SELECT price, sym FROM {trades}
          WHERE date = DATE '2024-01-02' AND size >= 3 ORDER BY sym
        """),
            [(2.25, "MSFT"), (1.5, "ORCL")],
        )
        self.assertEqual(
            self.query(
                f"SELECT size FROM {trades} WHERE sym IN ('IBM','ORCL') ORDER BY size"
            ),
            [(2,), (5,), (10,)],
        )
        self.assertEqual(
            self.query(f"SELECT count(*) FROM {trades} WHERE price IS NULL"), [(2,)]
        )
        self.assertEqual(
            self.query("""
          SELECT id FROM kdb.main.kdb('build/fixtures/many') WHERE id >= 19999 ORDER BY id
        """),
            [(19999,), (20000,)],
        )

    def test_partition_pruning(self):
        splay(self.tmp / "2023.01.01/t", v=b"corrupt")
        splay(self.tmp / "2023.01.02/t", v=col(6, "i", [22]))
        relation = f"kdb.main.kdb('{self.tmp}', 't')"
        self.assertEqual(
            self.query(f"SELECT v FROM {relation} WHERE date=DATE '2023-01-02'"),
            [(22,)],
        )
        self.assertEqual(
            self.query(f"SELECT v FROM {relation} WHERE date>DATE '2023-01-01'"),
            [(22,)],
        )
        with self.assertRaisesRegex(duckdb.Error, "header"):
            self.query(f"SELECT * FROM {relation}")

    def test_sorted_and_parted_pruning(self):
        t = self.tmp / "t"
        # Bad booleans outside the selected range prove that payload data
        # from excluded groups / sorted blocks was never decoded.
        splay(
            t,
            id=col(7, "q", range(20000), attr=1),
            v=col(1, "B", [1] * 10000 + [2] * 10000),
        )
        fn = f"kdb.main.kdb('{t}')"
        self.assertEqual(self.query(f"select v from {fn} where id=123"), [(True,)])
        index = pack("BBBB4xq", 254, 32, 6, 3, 4) + pack("iiii", 10, 10, 20, 20)
        index += pack("BBBB4xqii", 254, 32, 6, 2, 2, 10, 20)
        index += pack("BBBB4xqqqq", 254, 32, 7, 0, 3, 0, 2, 4)
        splay(t, id=index, v=col(1, "B", [2, 2, 1, 0]))
        self.assertEqual(
            self.query(f"select v from {fn} where id=20"), [(True,), (False,)]
        )
        with self.assertRaisesRegex(duckdb.Error, "invalid kdb boolean"):
            self.query(f"select v from {fn} where id=10")
        (t / "id").write_bytes(index[:-16] + pack("qq", 5, 4))
        with self.assertRaisesRegex(duckdb.Error, "parted index"):
            self.query(f"select v from {fn} where id=20")

    def test_segmented(self):
        for segment, val in [("west", 11), ("east", 12)]:
            splay(self.tmp / segment / "2024.02/trade", x=col(6, "i", [val]))
        par = self.tmp / "par.txt"
        par.write_text("west/\r\neast\n")
        sql = f"SELECT month, sum(x) FROM kdb.main.kdb('{self.tmp}', 'trade') GROUP BY month"
        self.assertEqual(self.query(sql), [(dt.date(2024, 2, 1), 23)])
        par.write_text("west\n./west\n")
        with self.assertRaisesRegex(duckdb.Error, "duplicate segment"):
            self.query(sql)

    def test_legacy_layout(self):
        t = self.tmp / "t"
        (self.tmp / "domain").write_bytes(b"\xff\x01" + names(["north", "south"]))
        splay(
            t,
            region=b"\xfedomain".ljust(16, b"\0") + pack("qiii", 3, 1, I32_NULL, 0),
            items=col(83, "q", [0, 2, 3]),
            text=col(87, "q", [3, 3, 5]),
        )
        (t / "items#").write_bytes(pack("iii", 1, I32_NULL, 3))
        (t / "text#").write_bytes(b"abcde")
        self.assertEqual(
            self.query(f"SELECT * FROM kdb.main.kdb('{t}')"),
            [("south", [], "abc"), (None, [1, None], ""), ("north", [3], "de")],
        )

        self.attach_market()
        self.query("insert into market.t values ('extra',[4,5],'z'),(null,[],'')")
        self.assertEqual(
            self.query("select * from market.t limit 2 offset 3"),
            [("extra", [4, 5], "z"), (None, [], "")],
        )
        self.assertEqual(
            (t / "region").read_bytes()[24:], pack("iiiii", 1, I32_NULL, 0, 2, I32_NULL)
        )

    def test_arena_symbols_and_nested_lists(self):
        t = self.tmp / "t"
        splay(t, items=page(77, 1) + pack("q", 0))
        (t / "items##").write_bytes(b"\xff\x01" + names(["x", "y"]))
        (t / "items#").write_bytes(
            page(4)
            + pack("BBBx4xQQQ", 251, 0, 77, 2, 32, 42)
            + pack("BBii", 138, 2, 1, 0)
            + pack("BB", 138, 0)
        )
        self.assertEqual(
            self.query(f"SELECT * FROM kdb.main.kdb('{t}')"), [([["y", "x"], []],)]
        )

    def test_multibatch_copy_append(self):
        dest = self.tmp / "trades"
        for begin, end in [(0, 12000), (12000, 12002)]:
            opt = ", on_exists 'append'" if begin else ""
            copied = self.query(f"""
                COPY (SELECT i, 'test'||i AS tag, i*0.5::DOUBLE AS price
                      FROM range({begin},{end}) t(i) ORDER BY i)
                TO '{dest}' (FORMAT 'kdb.kdb'{opt})
            """)
            self.assertEqual(copied, [(end - begin,)])
        relation = f"kdb.main.kdb('{dest}')"
        self.assertEqual(
            self.query(
                f"SELECT count(*),sum(i),bool_and(tag='test'||i) FROM {relation}"
            ),
            [(12002, 12001 * 12002 // 2, True)],
        )
        self.assertEqual(
            self.query(f"SELECT * FROM {relation} WHERE i>=11999 ORDER BY i"),
            [(i, f"test{i}", i / 2) for i in range(11999, 12002)],
        )
        self.assertEqual((dest / "i").read_bytes(), col(7, "q", range(12002)))

    def test_compression(self):
        for method in ["q", "gzip", "lz4", "snappy", "zstd"]:
            with self.subTest(method):
                dest = self.tmp / method
                self.query(f"""
                    COPY (SELECT i%7 AS id, 'açúcar' AS txt FROM range(18000) t(i) ORDER BY i)
                    TO '{dest}' (FORMAT 'kdb.kdb', compression_method '{method}')
                """)
                self.assertEqual(
                    self.query(
                        f"SELECT sum(id), bool_and(txt='açúcar') FROM kdb.main.kdb('{dest}')"
                    ),
                    [(sum(i % 7 for i in range(18000)), True)],
                )
                data = (dest / "id").read_bytes()
                self.assertEqual(data[:8], b"kxzipped")
                if method == "gzip":
                    # Check actual native block contents independently of the C++ decoder.
                    (n,) = struct.unpack_from("<Q", data, len(data) - 8)
                    self.assertEqual(n, 2)
                    self.assertEqual(
                        struct.unpack_from("<Q", data, len(data) - 16 - 8 * n)[0],
                        131072,
                    )
                    plain, pos = [], 8
                    for length, codec in struct.iter_unpack(
                        "<II", data[-8 * (n + 1) : -8]
                    ):
                        self.assertEqual(codec, 2)
                        plain.append(zlib.decompress(data[pos : pos + length]))
                        pos += length
                    self.assertEqual(
                        b"".join(plain), col(7, "q", [i % 7 for i in range(18000)])
                    )

    def test_copy_types_and_empty(self):
        dest = self.tmp / "types"
        source = """SELECT 1::SMALLINT AS s, 3::UTINYINT AS b, 3.25::FLOAT AS f,
            NULL::INTEGER AS n, DATE '1999-12-01' AS d, TIME '09:30:01.123' AS t,
            TIMESTAMP_NS '2000-01-01 00:00:00.123456789' AS ts,
            [1,NULL,3]::INTEGER[] AS numbers, repeat('a', 300) AS txt, '' AS blank"""
        self.query(f"COPY ({source}) TO '{dest}' (FORMAT 'kdb.kdb')")
        self.assertEqual(
            self.query(f"SELECT * FROM kdb.main.kdb('{dest}')"), self.query(source)
        )
        self.assertEqual((dest / "ts").read_bytes(), col(12, "q", [123456789]))
        self.query(
            f"COPY (SELECT 1 i WHERE false) TO '{self.tmp}/empty' (FORMAT 'kdb.kdb')"
        )
        self.assertEqual(
            self.query(f"SELECT i FROM kdb.main.kdb('{self.tmp}/empty')"), []
        )
        self.query(
            f"COPY (SELECT [1,2] AS xs WHERE false) TO '{self.tmp}/lists' (FORMAT 'kdb.kdb')"
        )
        info = self.query(f"DESCRIBE FROM kdb.main.kdb('{self.tmp}/lists')")
        self.assertEqual(info[0][1], "INTEGER[]")

    def test_copy_database(self):
        dest = self.tmp / "hdb"
        source = "kdb.main.kdb('build/fixtures','trade')"
        self.query(f"""COPY (SELECT * FROM {source}) TO '{dest}'
                  (FORMAT 'kdb.kdb', table_name 'trade', partition_column 'date', symbol_columns 'sym')""")
        result = f"kdb.main.kdb('{dest}','trade')"
        self.assertEqual(
            self.query(f"FROM {result} ORDER BY ALL"),
            self.query(f"FROM {source} ORDER BY ALL"),
        )
        self.assertEqual((dest / "sym").read_bytes()[8:], b"IBM\0MSFT\0ORCL\0")
        self.assertEqual(
            (dest / "2024.01.02/trade/sym").read_bytes(),
            page(20, domain=b"sym") + pack("qqq", 2, 1, I64_NULL),
        )
        self.assertFalse((dest / "2024.01.01/trade/date").exists())

    def test_no_partial_write(self):
        dest = self.tmp / "t"
        sql = f"COPY (SELECT 1 i, 'valid' AS txt) TO '{dest}' (FORMAT 'kdb.kdb')"
        self.query(sql)
        before = {p.name: p.read_bytes() for p in dest.iterdir()}
        with self.assertRaisesRegex(duckdb.Error, "already exists"):
            self.query(sql)
        with self.assertRaisesRegex(duckdb.Error, "NULL"):
            self.query(f"""COPY (SELECT i::INTEGER AS i,
                         IF(i=9999,NULL,'ok') AS txt FROM range(10000) t(i))
                         TO '{dest}' (FORMAT 'kdb.kdb', on_exists 'append')""")
        self.assertEqual(before, {p.name: p.read_bytes() for p in dest.iterdir()})
        self.assertEqual(list(self.tmp.iterdir()), [dest])
        self.assertEqual(self.query(f"FROM kdb.main.kdb('{dest}')"), [(1, "valid")])

    def test_bad_inputs(self):
        t = self.tmp / "invalid"
        splay(t, id=col(6, "i", [42]), sym=page(20, domain=b"sym") + pack("q", 5))
        (self.tmp / "sym").write_bytes(b"\xff\x01" + names(["a"]))
        self.assertEqual(self.query(f"SELECT id FROM kdb.main.kdb('{t}')"), [(42,)])
        with self.assertRaisesRegex(duckdb.Error, "symbol index"):
            self.query(f"SELECT * FROM kdb.main.kdb('{t}')")
        with self.assertRaisesRegex(duckdb.Error, "invalid kdb file name"):
            self.query(f"SELECT * FROM kdb.main.kdb('{self.tmp}', '../bad')")


if __name__ == "__main__":
    unittest.main(verbosity=2)
