"""Opt-in, disposable scale workloads for a built worker. Run make check first."""

import argparse
import hashlib
import json
import os
import platform
import shutil
import struct
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import duckdb
import psutil
from interop import CODECS, clickhouse

ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / "build/vgi-kdb-files"
GIB = 1 << 30


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def space(path, needed):
    free = shutil.disk_usage(path).free
    if free < needed + 4 * GIB:
        raise RuntimeError(
            f"Need {needed / GIB:.1f} GiB plus 4 GiB reserve, have {free / GIB:.1f} GiB"
        )


class Report:
    def __init__(self, path):
        self.path = path
        self.data = dict(
            platform=platform.platform(),
            duckdb=duckdb.__version__,
            worker=WORKER.name,
            rss_sample_ms=100,
            stages=[],
        )
        self.process = psutil.Process()

    def save(self):
        if self.path:
            self.path.write_text(json.dumps(self.data, indent=2) + "\n")

    @contextmanager
    def measure(self, stage, rows, dbdir):
        result = dict(stage=stage, rows=rows, status="running")
        self.data["stages"].append(result)
        print(stage, rows, flush=True)
        self.save()
        stop = threading.Event()

        def sample():
            while not stop.is_set():
                workers = 0
                for child in self.process.children(recursive=True):
                    try:
                        if child.name().startswith("vgi-kdb"):
                            workers += child.memory_info().rss
                    except psutil.NoSuchProcess:
                        pass
                for key, n in (
                    ("worker_rss_bytes", workers),
                    ("client_rss_bytes", self.process.memory_info().rss),
                ):
                    result[key] = max(n, result.get(key, 0))
                stop.wait(0.1)

        monitor = threading.Thread(target=sample, daemon=True)
        monitor.start()
        start = time.perf_counter()
        try:
            yield result
            result["status"] = "passed"
        except BaseException as exc:
            result["status"] = "failed"
            result["error"] = str(exc)[:500]
            raise
        finally:
            elapsed = time.perf_counter() - start
            stop.set()
            monitor.join()
            result.update(
                seconds=round(elapsed, 4),
                rows_per_second=round(rows / elapsed),
                catalog_bytes=sum(
                    p.stat().st_size for p in dbdir.rglob("*") if p.is_file()
                ),
            )
            self.save()
            print(json.dumps(result), flush=True)


@contextmanager
def connect(root, options="", threads=1):
    with duckdb.connect(config={"threads": threads, "memory_limit": "512MB"}) as db:
        db.execute("LOAD vgi FROM query_farm")
        db.execute(
            "ATTACH 'kdb' AS m (TYPE vgi, LOCATION ?, DATABASE ?)",
            [f"{WORKER} {options}".strip(), str(root)],
        )
        proto = db.execute(
            "SELECT protocol_version FROM vgi_protocols(catalog:='m') WHERE protocol_name='vgi.v3'"
        ).fetchone()
        require(proto == ("3.4.0",), proto)
        yield db


def check_dense(db, n, table="dense"):
    actual = db.execute(f"""SELECT count(*),sum(id),count(*) FILTER (WHERE id IS DISTINCT FROM pos)
      FROM (SELECT id,row_number() OVER ()-1 AS pos FROM m.{table})""").fetchone()
    require(actual == (n, n * (n - 1) // 2, 0), actual)


def dense(root, n, report, exe):
    space(root, n * 24)
    with connect(root) as db:
        with report.measure("dense.copy", n, root):
            count = db.execute(f"""COPY (SELECT i AS id FROM range({n}) r(i))
                TO '{root}/dense' (FORMAT 'm.kdb')""").fetchone()
            require(count == (n,), count)
            require((root / "dense/id").stat().st_size == 16 + 8 * n, "short column")
    with connect(root) as db:
        with report.measure("dense.scan", n, root):
            check_dense(db, n)
        with report.measure("dense.copy_from", n, root):
            db.execute("CREATE TEMP TABLE imported (id BIGINT)")
            count = db.execute(
                f"COPY imported FROM '{root}/dense' (FORMAT 'm.kdb')"
            ).fetchone()
            require(count == (n,), count)
            actual = db.execute(
                "SELECT count(*), sum(id), min(id), max(id) FROM imported"
            ).fetchone()
            require(actual == (n, n * (n - 1) // 2, 0, n - 1), actual)
            db.execute("DROP TABLE imported")
        if exe:
            with report.measure("dense.clickhouse", n, root) as stats:
                query = """SELECT version(),count(),sum(id),countIf(id!=rowNumberInAllBlocks())
                FROM kdb('catalog/dense')"""
                result = clickhouse(exe, root.parent, query)
                version, *fields = result.strip().split("\t")
                stats["clickhouse"] = version
                require(list(map(int, fields)) == [n, n * (n - 1) // 2, 0], fields)
        extra = 100003
        space(root, n * 9)
        with report.measure("dense.append", extra, root):
            db.execute(f"INSERT INTO m.dense SELECT * FROM range({n},{n + extra})")
        with report.measure("dense.after_append", n + extra, root):
            check_dense(db, n + extra)


def snapshot(root):
    result = {}
    for p in root.rglob("*"):
        if p.is_file():
            with p.open("rb") as f:
                result[p.relative_to(root)] = hashlib.file_digest(
                    f, "sha256"
                ).hexdigest()
        else:
            result[p.relative_to(root)] = None
    return result


def trades(root, n, report, exe):
    space(root, n * 160 + 128 * 1024**2)
    span = (n + 15) // 16
    start_ns = 1726012345123456789

    def generate(begin, end, bad=False):
        symbol = "'S'||(i%10007)::varchar"
        if bad:
            symbol = f"CASE WHEN i={end - 1} THEN '' ELSE {symbol} END"
        return f"""SELECT DATE '2025-01-01'+(i//{span})::INT AS date, i AS id,
            {symbol} AS sym, make_timestamp_ns({start_ns}+i) AS ts,
            (i%10000)*0.25::double AS price,
            CASE WHEN i%23=0 THEN NULL ELSE i::integer END AS qty
            FROM range({begin},{end}) r(i)"""

    def check(db, rows, table="m.trade"):
        result = db.execute(f"""SELECT count(*),count(*) FILTER (WHERE
            id IS DISTINCT FROM pos OR
            date IS DISTINCT FROM DATE '2025-01-01'+(pos//{span})::INT OR
            sym IS DISTINCT FROM 'S'||(pos%10007)::varchar OR
            epoch_ns(ts) IS DISTINCT FROM {start_ns}+pos OR
            price IS DISTINCT FROM (pos%10000)/4 OR
            qty IS DISTINCT FROM CASE WHEN pos%23=0 THEN NULL ELSE pos END)
            FROM (SELECT *,row_number() OVER ()-1 AS pos FROM {table})""").fetchone()
        require(result == (rows, 0), result)

    with connect(root) as db:
        with report.measure("trade.copy", n, root):
            count = db.execute(f"""COPY ({generate(0, n)}) TO '{root}'
                (FORMAT 'm.kdb',table_name 'trade', partition_column 'date',
                symbol_columns 'sym', sort_columns 'id', compression_method 'lz4')""").fetchone()
            require(count == (n,), count)
    options = "--order-by trade=id"
    batch = min(span, 10003)
    total = n + 10 * batch
    with connect(root, options) as db:
        with report.measure("trade.scan", n, root):
            check(db, n)
        with report.measure("trade.copy_from", n, root):
            db.execute("CREATE TEMP TABLE imported AS FROM m.trade LIMIT 0")
            count = db.execute(f"""COPY imported FROM '{root}'
                (FORMAT 'm.kdb', table_name 'trade')""").fetchone()
            require(count == (n,), count)
            check(db, n, "imported")
            db.execute("DROP TABLE imported")
        # A query folded to EMPTY_RESULT must see rows added after PREPARE.
        tail = f"SELECT id FROM m.trade WHERE id >= {n}"
        plan = db.execute("EXPLAIN (FORMAT JSON) " + tail).fetchone()[1]
        require(json.loads(plan)[0]["name"] == "EMPTY_RESULT", plan)
        db.execute(f"PREPARE trade_tail AS SELECT count(*) FROM ({tail})")
        require(
            db.execute("EXECUTE trade_tail").fetchone() == (0,), "nonempty initial tail"
        )
        with report.measure("trade.append_10", total - n, root):
            for begin in range(n, total, batch):
                db.execute(f"INSERT INTO m.trade {generate(begin, begin + batch)}")
                count = db.execute("EXECUTE trade_tail").fetchone()
                require(count == (begin + batch - n,), count)
    with connect(root, options) as db:
        before = snapshot(root)
        extra = min(100003, span)
        with report.measure("trade.rollback", extra, root):
            db.execute("BEGIN")
            db.execute(f"INSERT INTO m.trade {generate(total, total + extra)}")
            count = db.execute("SELECT count(*) FROM m.trade").fetchone()
            require(count == (total + extra,), count)
            db.execute("ROLLBACK")
            require(snapshot(root) == before, "rollback changed files")
        with report.measure("trade.bad_last_symbol", extra, root):
            try:
                db.execute(
                    f"INSERT INTO m.trade {generate(total, total + extra, bad=True)}"
                )
            except duckdb.Error as exc:
                require("valid non-null symbols" in str(exc), str(exc))
            else:
                raise AssertionError("accepted invalid final symbol")
            require(snapshot(root) == before, "failed insert changed files")
    with connect(root, options) as db:
        with report.measure("trade.after_append", total, root):
            check(db, total)

    # The final partition is partial. Verify it and up to three preceding
    # partitions without relying on the order in which workers finish.
    last_day = (total - 1) // span
    first_day = max(0, last_day - 3)
    with connect(root, threads=4) as db:
        with report.measure("trade.parallel_tail", total - first_day * span, root):
            result = db.execute(f"""SELECT date - DATE '2025-01-01',count(*),
                min(id),max(id),sum(id),sum(qty IS NULL)
                FROM m.trade WHERE date>=DATE '2025-01-01'+{first_day}
                GROUP BY date ORDER BY date""").fetchall()
            expected = []
            for day in range(first_day, last_day + 1):
                lo, hi = day * span, min(total, (day + 1) * span)
                expected.append(
                    (
                        day,
                        hi - lo,
                        lo,
                        hi - 1,
                        (hi - lo) * (lo + hi - 1) // 2,
                        (hi - 1) // 23 - (lo - 1) // 23,
                    )
                )
            require(result == expected, (result, expected))

    if not exe:
        return
    # Both engines scan in partition order with a single thread. Use the
    # physical position as the oracle, so repeated or missing IDs fail too.
    with report.measure("trade.clickhouse_scan", total, root) as stats:
        output = clickhouse(
            exe,
            root.parent,
            f"""
            SELECT version(), count(), countIf(id!=pos OR
                date!=toDate32('2025-01-01')+intDiv(pos,{span}) OR
                sym!=concat('S',toString(pos%10007)) OR
                toUnixTimestamp64Nano(ts)!={start_ns}+pos OR price!=(pos%10000)/4 OR
                if(pos%23=0,isNotNull(qty),ifNull(qty,-1)!=pos))
            FROM (SELECT *, rowNumberInAllBlocks() AS pos FROM kdb('catalog','trade'))""",
        )
        version, count, errors = output.strip().split("\t")
        stats["clickhouse"] = version
        require((int(count), int(errors)) == (total, 0), output)

    with catalog() as source:
        with report.measure("clickhouse.write", n, source):
            clickhouse(
                exe,
                source.parent,
                f"""
                CREATE TABLE t (date Date32, id Int64, sym LowCardinality(String),
                    ts DateTime64(9), price Float64, qty Nullable(Int32))
                ENGINE=KDB('catalog','trade') PARTITION BY date ORDER BY id
                SETTINGS compression_method='zstd';
                INSERT INTO t SELECT toDate32('2025-01-01')+intDiv(number,{span}),
                    number,concat('S',toString(number%10007)),
                    fromUnixTimestamp64Nano(toInt64({start_ns}+number)),(number%10000)/4,
                    if(number%23=0,NULL,toInt32(number)) FROM numbers({n})""",
            )
        with connect(source, options) as db:
            with report.measure("clickhouse.worker_scan", n, source):
                check(db, n)
            with report.measure("clickhouse.worker_append", batch, source):
                db.execute(f"INSERT INTO m.trade {generate(n, n + batch)}")
        with connect(source, options) as db:
            with report.measure("clickhouse.after_append", n + batch, source):
                check(db, n + batch)


def mixed(root, n, report, codec):
    space(root, 400 * n + 32 * 1024**2)

    def generate(start, end):
        return f"""SELECT i AS id, CASE WHEN i%19=0 THEN repeat('x',145)
            WHEN i%17=0 THEN '' ELSE 'café-'||i::varchar END AS txt,
            CASE WHEN i%13=0 THEN []::INTEGER[]
            ELSE [i::INTEGER,NULL,-i::INTEGER] END AS levels
            FROM range({start},{end}) r(i)"""

    def check(db, end):
        actual = db.execute("""SELECT count(*), count(*) FILTER (WHERE
            id IS DISTINCT FROM pos OR
            txt IS DISTINCT FROM CASE WHEN pos%19=0 THEN repeat('x',145)
                WHEN pos%17=0 THEN '' ELSE 'café-'||pos::varchar END OR
            levels IS DISTINCT FROM CASE WHEN pos%13=0 THEN []::INTEGER[]
                ELSE [pos::INTEGER,NULL,-pos::INTEGER] END)
            FROM (SELECT *,row_number() OVER ()-1 AS pos FROM m.mixed)""").fetchone()
        require(actual == (end, 0), actual)

    name = f"mixed.{codec}"
    with connect(root) as db:
        with report.measure(name + ".copy", n, root):
            count = db.execute(f"""COPY ({generate(0, n)}) TO '{root}/mixed'
                (FORMAT 'm.kdb',compression_method '{codec}')""").fetchone()
            require(count == (n,), count)
    extra = 10003
    with connect(root) as db:
        with report.measure(name + ".scan", n, root):
            check(db, n)
        with report.measure(name + ".append", extra, root):
            db.execute(f"INSERT INTO m.mixed {generate(n, n + extra)}")
    with connect(root) as db:
        with report.measure(name + ".after_append", n + extra, root):
            check(db, n + extra)


@contextmanager
def apfs_volume(directory):
    """Keep the failure test on a new, size-limited image. Never fill a user path."""
    image = directory / "test.dmg"
    mount = directory / "mount"
    mount.mkdir()
    subprocess.run(
        [
            "hdiutil",
            "create",
            "-quiet",
            "-size",
            "128m",
            "-fs",
            "APFS",
            "-volname",
            "kdb-test",
            "-type",
            "UDIF",
            image,
        ],
        check=True,
    )
    subprocess.run(
        ["hdiutil", "attach", "-quiet", "-nobrowse", "-mountpoint", mount, image],
        check=True,
    )
    try:
        require(
            mount.is_mount()
            and mount.stat().st_dev != directory.stat().st_dev
            and 32 << 20 < shutil.disk_usage(mount).total <= 128 << 20,
            "expected a separate 128 MiB volume",
        )
        yield mount
    finally:
        subprocess.run(["hdiutil", "detach", "-quiet", mount], check=True)


def disk_full(directory, report):
    with apfs_volume(directory) as volume:
        root = volume / "catalog"
        root.mkdir()
        with connect(root) as db:
            db.execute(f"""COPY (SELECT i AS id FROM range(131077) r(i))
                TO '{root}/dense' (FORMAT 'm.kdb')""")
        before = snapshot(root)
        padding = volume / "padding"
        with padding.open("wb") as f:
            for _ in range((shutil.disk_usage(volume).free >> 20) - 9):
                f.write(os.urandom(1 << 20))
        queries = [
            "INSERT INTO m.dense SELECT * FROM range(131077,3131080)",
            f"COPY (SELECT i AS id FROM range(3000003) r(i)) TO '{root}/newtable' (FORMAT 'm.kdb')",
        ]
        for sql in queries:
            with report.measure(
                "apfs.failed_" + sql.split()[0].lower(), 3000003, root
            ) as stats:
                stats["free_bytes"] = shutil.disk_usage(volume).free
                require(
                    0 < stats["free_bytes"] < 16000000,
                    "invalid capacity for disk-full test",
                )
                with connect(root) as db:
                    try:
                        db.execute(sql)
                    except duckdb.Error as exc:
                        stats["write_error"] = str(exc).splitlines()[0]
                    else:
                        raise AssertionError("write exceeded the size of the volume")
                require(snapshot(root) == before, "out-of-space failure changed files")
                with connect(root) as db:
                    check_dense(db, 131077)
        padding.unlink()
        with report.measure("apfs.retry", 6000006, root):
            with connect(root) as db:
                for sql in queries:
                    db.execute(sql)
            with connect(root) as db:
                check_dense(db, 3131080)
                check_dense(db, 3000003, "newtable")


def sparse(root, report):
    # Sorted byte vector with 2**32 zeroes followed by a nonzero tail.
    # Probe sparse-file support before seeking beyond 4 GiB.
    table = root / "sparse"
    table.mkdir()
    (table / ".d").write_bytes(bytes([255, 1, 11, 0]) + struct.pack("<i", 0) + b"id\0")
    path = table / "id"
    with path.open("wb") as f:
        f.truncate(64 << 20)
        require(path.stat().st_blocks * 512 < (1 << 20), "requires sparse files")
        f.write(struct.pack("<BBBB4xQ", 254, 32, 4, 1, 0))
        f.seek(16 + (1 << 32))
        f.write(bytes([11, 12, 13]))
    with connect(root, "--max-rows-to-read 16384") as db:
        with report.measure("sparse.tail", 3, root) as stats:
            stats.update(
                logical_rows=(1 << 32) + 3, allocated_bytes=path.stat().st_blocks * 512
            )
            rows = db.execute(
                "SELECT id FROM m.sparse WHERE id>=11 ORDER BY id"
            ).fetchall()
            require(rows == [(11,), (12,), (13,)], rows)


@contextmanager
def catalog():
    with tempfile.TemporaryDirectory(prefix="kdbscale-") as tmp:
        space(tmp, 0)
        root = Path(tmp) / "catalog"
        root.mkdir()
        yield root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dense", type=int, metavar="ROWS")
    parser.add_argument("--trades", type=int, metavar="ROWS")
    parser.add_argument("--mixed", type=int, metavar="ROWS")
    parser.add_argument(
        "--apfs-full",
        action="store_true",
        help="macOS only, mount and fill a new 128 MiB disk image",
    )
    parser.add_argument("--sparse", action="store_true")
    parser.add_argument("--clickhouse", type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    sizes = [n for n in (args.dense, args.trades, args.mixed) if n is not None]
    if not (sizes or args.sparse or args.apfs_full) or any(n < 1 for n in sizes):
        parser.error("choose at least one workload and use positive row counts")
    if args.clickhouse and not (args.dense or args.trades):
        parser.error("--clickhouse requires --dense or --trades")
    if args.clickhouse:
        args.clickhouse = args.clickhouse.resolve(strict=True)
    if args.apfs_full and platform.system() != "Darwin":
        parser.error("--apfs-full requires macOS")
    report = Report(args.report)
    if args.dense:
        with catalog() as root:
            dense(root, args.dense, report, args.clickhouse)
    if args.trades:
        with catalog() as root:
            trades(root, args.trades, report, args.clickhouse)
    if args.mixed:
        for codec in CODECS:
            with catalog() as root:
                mixed(root, args.mixed, report, codec)
    if args.sparse:
        with catalog() as root:
            sparse(root, report)
    if args.apfs_full:
        with catalog() as root:
            disk_full(root, report)


if __name__ == "__main__":
    # A pooled worker can outlive its DuckDB connection. All workers in the
    # run need the same SDK scratch directory and its local key until the last
    # COPY finishes, even as we dispose of individual test catalogs.
    with tempfile.TemporaryDirectory(prefix="kdbscale-vgi-") as scratch:
        with patch.dict(os.environ, {"TMPDIR": scratch}):
            main()
