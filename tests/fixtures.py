"""Independent little-endian q encoders for SQL tests. No worker code or q runtime."""

import struct
import sys
from pathlib import Path

I32_NULL = -(2**31)
I64_NULL = -(2**63)


def pack(fmt, *values):
    return struct.pack("<" + fmt, *values)


def vec(code, fmt, values):
    return pack("BBi", code, 0, len(values)) + pack(fmt * len(values), *values)


def names(values, count=None):
    return pack("BBi", 11, 0, len(values) if count is None else count) + b"".join(
        s.encode() + b"\0" for s in values
    )


def general(*parts):
    return pack("BBi", 0, 0, len(parts)) + b"".join(parts)


def table(**cols):
    return b"\x62\x00\x63" + names(cols) + general(*cols.values())


def col(code, fmt, values, attr=0):
    return pack("BBBB4xq", 254, 32, code, attr, 0) + pack(fmt * len(values), *values)


def page(code, flag=0, domain=b""):
    return (
        b"\xfd\x20"
        + bytes(14)
        + domain.ljust(4064, b"\0")
        + pack("BBBx12x", 253, flag, code)
    )


def splay(path, **cols):
    path.mkdir(parents=True, exist_ok=True)
    (path / ".d").write_bytes(b"\xff\x01" + names(cols, count=0))
    for name, data in cols.items():
        (path / name).write_bytes(data)


def generate(root):
    root.mkdir(parents=True, exist_ok=True)
    (root / "sym").write_bytes(b"\xff\x01" + names(["IBM", "MSFT", "ORCL"], count=0))
    for date, indices, sizes in [
        ("2024.01.01", [0, 1, 0], [10, 7, 2]),
        ("2024.01.02", [2, 1, I64_NULL], [5, 3, I64_NULL]),
    ]:
        splay(
            root / date / "trade",
            sym=page(20, domain=b"sym") + pack("qqq", *indices),
            size=col(7, "q", sizes),
            price=col(9, "d", [1.5, 2.25, float("nan")]),
            date=b"shadowed by the virtual partition",
        )
    splay(root / "empty", id=col(6, "i", []))
    splay(root / "many", id=col(7, "q", range(20001), attr=1))
    (root / "keyed").write_bytes(
        b"\xff\x01\x63"
        + table(id=vec(6, "i", [1, 2]))
        + table(
            sym=names(["IBM", ""]),
            prices=general(vec(6, "i", [3, I32_NULL]), vec(6, "i", [])),
        )
    )
    splay(
        root / "types",
        flag=col(1, "B", [1, 0]),
        guid=col(2, "16s", [bytes(range(16)), bytes(16)]),
        octet=col(4, "B", [0, 255]),
        small=col(5, "h", [-7, -32768]),
        num=col(6, "i", [7, I32_NULL]),
        big=col(7, "q", [2**40, I64_NULL]),
        single=col(8, "f", [-3.5, float("nan")]),
        dbl=col(9, "d", [3.25, float("nan")]),
        ch=col(10, "c", [b"X", b" "]),
        symbol=b"\xff\x01" + names(["x", ""]),
        stamp=col(12, "q", [123456789, I64_NULL]),
        mon=col(13, "i", [-1, I32_NULL]),
        dayval=col(14, "i", [-1, I32_NULL]),
        dt=col(15, "d", [0.25, float("nan")]),
        span=col(16, "q", [-23, I64_NULL]),
        mins=col(17, "i", [61, I32_NULL]),
        secs=col(18, "i", [61, I32_NULL]),
        tm=col(19, "i", [1234, I32_NULL]),
    )


if __name__ == "__main__":
    if sys.argv[1:] == ["--samples"]:
        root = Path("samples")
        for day, syms, sizes, prices in [
            ("2024.01.02", ["IBM", "MSFT", "IBM"], [10, 7, 2], [160.0, 370.0, 161.0]),
            ("2024.01.03", ["ORCL", "MSFT", "IBM"], [5, 3, 8], [105.0, 372.0, 162.0]),
        ]:
            splay(
                root / "market" / day / "trade",
                sym=b"\xff\x01" + names(syms),
                size=col(7, "q", sizes),
                price=col(9, "d", prices),
            )
        (root / "market" / "quotes").write_bytes(
            b"\xff\x01" + table(
                sym=names(["IBM", "MSFT", "ORCL"]),
                bid=vec(9, "d", [161.75, 371.5, 104.875]),
                ask=vec(9, "d", [162, 372, 105]),
            )
        )
    else:
        generate(Path("build/fixtures"))
