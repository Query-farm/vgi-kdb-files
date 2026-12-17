"""Optional cross-check against the qless corpus revision in README.md.

Decode this specific dataset with struct independently of the C++ reader.
Check all logical cells including the nanosecond portion of each timestamp.
"""

import datetime as dt
import shutil
import struct
import tempfile
import sys
from pathlib import Path
import duckdb


def expected_column(table, name, symbols, n=1000):
    data = (table / name).read_bytes()
    if name == "string_data":
        # The corpus uses six-letter strings and two-byte vector headers.
        side = (table / "string_data#").read_bytes()[4096:]
        values = []
        for slot in struct.unpack_from(f"<{n}Q", data, 4096):
            offset = slot - (1 << 56)
            assert offset >= 0 and side[offset : offset + 2] == bytes([137, 6])
            values.append(side[offset + 2 : offset + 8].decode())
        return values
    if name.startswith("symbol_data"):
        return [symbols[i] for i in struct.unpack_from(f"<{n}q", data, 4096)]
    code = data[2]
    fmt = {
        1: "?",
        4: "B",
        5: "h",
        6: "i",
        7: "q",
        8: "f",
        10: "c",
        12: "q",
        14: "i",
        16: "q",
        19: "i",
    }[code]
    values = struct.unpack_from(f"<{n}" + fmt, data, 16)
    if code == 10:
        return [v.decode() if v != b" " else None for v in values]
    if code == 12:
        return [v + 946684800000000000 for v in values]
    if code == 14:
        return [dt.date(2000, 1, 1) + dt.timedelta(days=v) for v in values]
    if code == 19:
        return [
            (dt.datetime(2000, 1, 1) + dt.timedelta(milliseconds=v)).time()
            for v in values
        ]
    return values


def compare(root):
    symbols = (root / "sym").read_bytes()[8:-1].decode().split("\0")
    checked = 0
    with duckdb.connect() as con:
        con.execute(
            "SET allow_extension_repositories='allowed'; CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm WITH PREFIX 'https://duckdb-extensions.query.farm'; INSTALL vgi FROM query_farm; LOAD vgi FROM query_farm; ATTACH 'kdb' AS market (TYPE vgi, LOCATION './build/vgi-kdb-files')"
        )
        for path in [root / "splaytable", *sorted(root.glob("*/parttable"))]:
            names = (path / ".d").read_bytes()[8:-1].decode().split("\0")
            expected = [expected_column(path, name, symbols) for name in names]
            relation = "market.main.kdb(?, ?)"
            args = [str(root), path.name]
            if path.name == "parttable":
                relation += " WHERE date=?"
                args.append(dt.date.fromisoformat(path.parent.name.replace(".", "-")))
            exclude = "EXCLUDE (date)" if path.name == "parttable" else ""
            rows = con.execute(
                f"SELECT * {exclude} REPLACE (epoch_ns(timestamp_data) AS timestamp_data) FROM {relation}",
                args,
            ).fetchall()
            for i, (got, want) in enumerate(
                zip(rows, zip(*expected, strict=True), strict=True)
            ):
                if got != want:
                    diff = [
                        (name, x, y)
                        for name, x, y in zip(names, got, want, strict=True)
                        if x != y
                    ]
                    raise AssertionError((path, i, diff))
                checked += len(want)
    assert checked == 45000
    print(f"{checked} qless cells matched")


def check_appends(root):
    # Exercise writes against a copy of the actual kdb+ files. Decode the
    # committed columns independently, including arena references and enums.
    with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as con:
        target = Path(tmp) / "catalog"
        shutil.copytree(root, target)
        con.execute(
            "LOAD vgi FROM query_farm; ATTACH 'kdb' AS h (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE ?)",
            [str(target)],
        )
        for table, n in [("splaytable", 1000), ("parttable", 2000)]:
            count = con.execute(
                f"INSERT INTO h.{table} SELECT * FROM h.{table}"
            ).fetchone()
            assert count == (n,)
            assert con.execute(f"SELECT count(*) FROM h.{table}").fetchone() == (2 * n,)
        con.execute("DETACH h")
        assert (target / "sym").read_bytes() == (root / "sym").read_bytes()
        symbols = (root / "sym").read_bytes()[8:-1].decode().split("\0")
        checked = 0
        for source in [root / "splaytable", *sorted(root.glob("*/parttable"))]:
            dest = target / source.relative_to(root)
            for name in (source / ".d").read_bytes()[8:-1].decode().split("\0"):
                expected = expected_column(source, name, symbols)
                actual = expected_column(dest, name, symbols, 2000)
                if actual != expected + expected:
                    raise AssertionError((source, name))
                checked += len(actual)
        assert checked == 90000
        print(f"{checked} qless cells matched after catalog INSERT")


if __name__ == "__main__":
    root = Path(sys.argv[1]).resolve()
    compare(root)
    check_appends(root)
