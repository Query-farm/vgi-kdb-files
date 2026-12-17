"""Optional on-disk interoperability checks against independent implementations.

Run after make check. Supply an explicit path to a PeachQ build, a ClickHouse
build containing the KDB engine, or --qless with the Python package installed.
All exchanged files live in temporary directories. Never look up q on PATH.
"""

import argparse
import datetime as dt
import json
from pathlib import Path
import struct
import subprocess
import tempfile

import duckdb

WORKER = Path(__file__).resolve().parents[1] / "build/vgi-kdb-files"
CODECS = {"none": 0, "q": 0, "gzip": 6, "snappy": 0, "lz4": 9, "zstd": 3}
N = 4099  # Several 4 KiB blocks and a short final block.
TRADE = """
n:4099
t:([]id:til n;x:n#42 0N -5i;txt:n#("alpha";"";140#"z");vals:n#(1 2i;`int$();0N -3i);sym:n#`ABC`IBM`X)
a:([]id:enlist n;x:enlist 7i;txt:enlist "fresh";vals:enlist 2 3i;sym:enlist `NEW)
"""
TYPES = """
v:([]b:101b;g:("G"$"8c6b8b64-6815-6084-0a3e-178401251b68";0Ng;0Ng);x:0x00ff77;h:1 0N -3h;i:4 5 0Ni;j:1 -2 0Nj;e:0.5 1.25 0Ne;f:1.25 0n -1.0;c:"a Z";p:`timestamp$123456789 0N -1j;m:`month$0 13 0Ni;d:`date$-1 0 0Ni;z:`datetime$0 1 0n;n:`timespan$12 0N 1000000003j;u:`minute$0 1439 0Ni;v:`second$36061 0 0Ni;w:`time$1 86399999 0Ni)
"""


def run(executable, directory, *args):
    result = subprocess.run(
        [executable, *args],
        cwd=directory,
        capture_output=True,
        stdin=subprocess.DEVNULL,
        text=True,
        timeout=90,
    )
    if result.returncode:
        raise RuntimeError(
            f"{executable.name} failed in {directory.name}: "
            f"{result.stdout[-800:]} {result.stderr[-1200:]}"
        )
    return result.stdout


def peach(executable, directory, script):
    file = directory / "test.q"
    file.write_text(script + '\nshow "INTEROP_OK"\nexit 0\n')
    output = run(executable, directory, file.name, "-q")
    if '"INTEROP_OK"' not in output.splitlines():
        raise AssertionError(f"PeachQ did not finish: {output[-400:]}")


def connect(path):
    con = duckdb.connect()
    con.execute("LOAD vgi FROM query_farm")
    con.execute(
        "ATTACH 'kdb' AS m (TYPE vgi, LOCATION ?, DATABASE ?)", [str(WORKER), str(path)]
    )
    return con


def check_codec(column, codec):
    # Check a repetitive column so a raw fallback block cannot pass for
    # successful interoperability with a specific compression algorithm.
    data = column.read_bytes()
    if codec == 0:
        assert data.startswith(b"\xfe\x20"), column
        return
    assert data.startswith(b"kxzipped"), column
    count = struct.unpack_from("<Q", data, len(data) - 8)[0]
    assert count > 1, column
    directory = data[-8 * (1 + count) : -8]
    assert any(c == codec for _, c in struct.iter_unpack("<II", directory)), column


def check_peach_types(exe, tmp):
    directory = tmp / "scalar"
    directory.mkdir()
    peach(
        exe,
        directory,
        TYPES
        + """
`:splayed/ set v
`:flat set v
`:keyed set 1!v
""",
    )
    day = dt.date
    stamp = dt.datetime
    clock = dt.time
    expected = [
        (
            True,
            "8c6b8b64-6815-6084-0a3e-178401251b68",
            0,
            1,
            4,
            1,
            0.5,
            1.25,
            "a",
            946684800123456789,
            day(2000, 1, 1),
            day(1999, 12, 31),
            stamp(2000, 1, 1),
            12,
            clock(),
            clock(10, 1, 1),
            clock(0, 0, 0, 1000),
        ),
        (
            False,
            None,
            255,
            None,
            5,
            -2,
            1.25,
            None,
            None,
            None,
            day(2001, 2, 1),
            day(2000, 1, 1),
            stamp(2000, 1, 2),
            None,
            clock(23, 59),
            clock(),
            clock(23, 59, 59, 999000),
        ),
        (
            True,
            None,
            119,
            -3,
            None,
            None,
            None,
            -1.0,
            "Z",
            946684799999999999,
            None,
            None,
            None,
            1000000003,
            None,
            None,
            None,
        ),
    ]
    with connect(directory) as db:
        for name in ("flat", "keyed", "splayed"):
            rows = db.execute(
                f"SELECT * REPLACE (epoch_ns(p) AS p) FROM m.{name}"
            ).fetchall()
            assert rows == expected, (name, rows)
        db.execute(f"""COPY m.splayed TO '{directory}/exported'
                (FORMAT 'm.kdb', native_types 'g:guid,c:char,m:month,z:datetime,n:timespan,u:minute,v:second')""")
    peach(
        exe,
        directory,
        TYPES
        + """
if[not v~select from get `:exported/;show "scalar export mismatch";exit 2]
""",
    )
    print(
        "PeachQ: 17 scalar types, nulls, serialized, keyed, splayed and native type export passed"
    )


def check_peach(exe, tmp):
    check_peach_types(exe, tmp)
    for codec, (method, level) in enumerate(CODECS.items()):
        directory = tmp / method
        directory.mkdir()
        peach(
            exe,
            directory,
            TRADE
            + f"""
s:.Q.en[`:.;t]
(`:trades/;12;{codec};{level}) set s
""",
        )
        check_codec(directory / "trades/x", codec)
        with connect(directory) as db:
            rows = db.execute("SELECT * FROM m.trades ORDER BY id").fetchall()
            assert len(rows) == N
            for i, actual in enumerate(rows):
                j = i % 3
                expected = (
                    i,
                    (42, None, -5)[j],
                    ("alpha", "", "z" * 140)[j],
                    ([1, 2], [], [None, -3])[j],
                    ("ABC", "IBM", "X")[j],
                )
                assert actual == expected, (method, i, actual, expected)
            db.execute(f"""COPY m.trades TO '{directory}/outdb'
                        (FORMAT 'm.kdb', table_name 'exported', symbol_columns 'sym',
                        compression_method '{method}', compression_block_size 4096)""")
            db.execute("INSERT INTO m.trades VALUES (4099,7,'fresh',[2,3],'NEW')")
        check_codec(directory / "trades/x", codec)
        check_codec(directory / "outdb/exported/x", codec)
        # Fresh processes force both symbol domains and all sidecars to be
        # loaded from disk. Compare native typed values, not printed samples.
        for path, expected in (("trades", "(t,a)"), ("outdb/exported", "t")):
            domain = "outdb/sym" if "/" in path else "sym"
            peach(
                exe,
                directory,
                TRADE
                + f"""
sym:get `:{domain}
u:select from get `:{path}/
if[not {expected}~update sym:`symbol$sym from u;show "mismatch in {path}";exit 2]
""",
            )
        print(
            f"PeachQ {method}: {N} rows read, exported and reloaded, plus native-file append passed"
        )


def clickhouse(exe, directory, sql):
    return run(
        exe,
        directory,
        "local",
        "--path",
        str(directory / "local_state"),
        "--enable_kdb=1",
        "--max_threads=1",
        "--output_format_json_quote_64bit_integers=0",
        "-q",
        sql,
    )


def check_clickhouse(exe, tmp):
    directory = tmp / "clickhouse"
    directory.mkdir()
    version = clickhouse(exe, directory, "SELECT version()").strip()
    print(f"ClickHouse local {version}")
    for codec, method in enumerate(CODECS):
        case = directory / method
        case.mkdir()
        clickhouse(
            exe,
            case,
            f"""
            CREATE TABLE t (date Date32, id Int64, sym LowCardinality(String),
                price Float64, label String, qty Array(Nullable(Int32)))
            ENGINE=KDB('source','trades') PARTITION BY date ORDER BY id
            SETTINGS compression_method='{method}', compression_block_size=4096;
            INSERT INTO t SELECT toDate32('2024-01-01') + (number%2), number,
                if(number%2=0,'AAPL','IBM'), number*0.25,
                if(number%2=0,'alpha',repeat('z',140)), [toInt32(number),NULL,-7]
                FROM numbers({N});
        """,
        )
        src = case / "source"
        out = case / "export"
        check_codec(src / "2024.01.01/trades/id", codec)
        select = "SELECT date::VARCHAR,id,sym,price,label,qty FROM m.trades ORDER BY id"
        expected = [
            (
                f"2024-01-0{1 + i % 2}",
                i,
                "IBM" if i % 2 else "AAPL",
                i * 0.25,
                "z" * 140 if i % 2 else "alpha",
                [i, None, -7],
            )
            for i in range(N)
        ]
        extra = [
            ("2024-01-01", N, "NEW", 0, "extra", [7, None]),
            ("2024-01-03", N + 1, "IBM", 99, "", []),
        ]
        append = f"VALUES ('2024-01-01',{N},'NEW',0,'extra',[7,NULL]),('2024-01-03',{N + 1},'IBM',99,'',[])"
        with connect(src) as db:
            assert db.execute(select).fetchall() == expected, method
            db.execute(f"""COPY (SELECT * FROM m.trades ORDER BY id)
                TO '{out}' (FORMAT 'm.kdb',table_name 'trades',partition_column 'date',
                symbol_columns 'sym',sort_columns 'id',compression_method '{method}',
                compression_block_size 4096)""")
            db.execute("INSERT INTO m.trades " + append)
        # Both engines extend the other writer's files, including an
        # existing partition, a new partition and a previously unseen symbol.
        for folder, want in (("source", expected + extra), ("export", expected)):
            check_codec(case / folder / "2024.01.01/trades/id", codec)
            result = clickhouse(
                exe,
                case,
                f"""
                SELECT date,id,sym,price,label,qty FROM kdb('{folder}','trades')
                ORDER BY id FORMAT JSONCompactEachRow
            """,
            )
            actual = [tuple(json.loads(line)) for line in result.splitlines()]
            assert actual == want, (folder, method)
        clickhouse(exe, case, "INSERT INTO FUNCTION kdb('export','trades') " + append)
        with connect(out) as db:
            assert db.execute(select).fetchall() == expected + extra, method
        print(f"ClickHouse {method}: {N} partitioned rows and two-way appends passed")

    clickhouse(
        exe,
        directory,
        """
        CREATE TABLE t (id Int32, m Array(Array(Int32)), labels Array(String),
                    tags Array(LowCardinality(String))) ENGINE=KDB('nested');
        INSERT INTO t VALUES (1,[[1,2],[],[-4]],['a','bee',''],['IBM','AAPL']), (2,[],[],[]);
    """,
    )
    nested = [
        (1, [[1, 2], [], [-4]], ["a", "bee", ""], ["IBM", "AAPL"]),
        (2, [], [], []),
        (3, [[7], []], ["c", ""], ["GOOG", "IBM"]),
    ]
    with connect(directory) as db:
        assert db.execute("FROM m.nested ORDER BY id").fetchall() == nested[:2]
        db.execute("INSERT INTO m.nested VALUES (3, [[7],[]], ['c',''],['GOOG','IBM'])")
        db.execute(
            f"COPY m.nested TO '{directory}/repacked' (FORMAT 'm.kdb',symbol_columns 'tags')"
        )
    for table in ("nested", "repacked"):
        assert (directory / table / "tags##").is_file()
        result = clickhouse(
            exe,
            directory,
            f"SELECT * FROM kdb('{table}') ORDER BY id FORMAT JSONCompactEachRow",
        )
        assert [tuple(json.loads(line)) for line in result.splitlines()] == nested, (
            table
        )
    print("ClickHouse: nested arrays, string lists and local symbol domains passed")


def check_qless(tmp):
    import qless

    root = tmp / "reader"
    root.mkdir()
    with connect(root) as db:
        db.execute(f"""COPY (SELECT i AS id, (i*0.25)::DOUBLE AS px,
                   CASE WHEN i%2=0 THEN 'IBM' ELSE 'AAPL' END AS sym,
                   lpad(i::VARCHAR,6,'0') AS txt FROM range({N}) r(i) ORDER BY i)
                   TO '{root}/db' (FORMAT 'm.kdb',table_name 'trades',symbol_columns 'sym')""")

    def read(n):
        # qless expects six-character text entries for its local string dictionary.
        frame = qless.HDB(root / "db").read_table(
            "trades", columns=["id", "px", "sym", "txt"]
        )
        assert len(frame) == n
        for i, row in enumerate(frame.itertuples(index=False, name=None)):
            assert row == (i, i * 0.25, "AAPL" if i % 2 else "IBM", f"{i:06}"), (i, row)

    read(N)
    with connect(root / "db") as db:
        db.execute(f"INSERT INTO m.trades VALUES ({N},{N * 0.25},'AAPL','{N:06}')")
    read(N + 1)
    print(f"qless Python reader: {N} fresh rows and {N + 1} after append passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--peachq", type=Path, help="Path to the executable built from PeachQ sources"
    )
    parser.add_argument(
        "--qless", action="store_true", help="Use the installed qless module"
    )
    parser.add_argument(
        "--clickhouse", type=Path, help="ClickHouse binary with PR 140426"
    )
    args = parser.parse_args()
    if not (args.peachq or args.qless or args.clickhouse):
        parser.error("choose an implementation to test")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        if args.qless:
            check_qless(root)
        if args.peachq:
            check_peach(args.peachq.resolve(strict=True), root)
        if args.clickhouse:
            check_clickhouse(args.clickhouse.resolve(strict=True), root)


if __name__ == "__main__":
    main()
