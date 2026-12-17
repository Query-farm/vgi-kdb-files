"""Package a native build and test the actual archive before publishing it."""

import gzip
import hashlib
import json
import platform
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

import duckdb

PROJECT = Path(__file__).resolve().parents[1]
BUILD = PROJECT / "build"
WORKER = "vgi-kdb-files"


def stage(directory, triplet):
    shutil.copy2(BUILD / WORKER, directory / WORKER)
    for name in ("LICENSE", "README.md"):
        shutil.copyfile(PROJECT / name, directory / name)
    shutil.copytree(PROJECT / "docs", directory / "docs")
    shutil.copytree(BUILD / "samples/market", directory / "samples/market")
    notices = directory / "licenses"
    notices.mkdir()
    for dep, name in (("sdk", "vgi-cpp"), ("rpc", "vgi-rpc-cpp")):
        source = BUILD / "_deps" / f"{dep}-src"
        for doc in ("LICENSE", "NOTICE"):
            if doc == "LICENSE" or (source / doc).is_file():
                shutil.copyfile(source / doc, notices / f"{name}-{doc}")
    share = BUILD / "vcpkg_installed" / triplet / "share"
    if not (share / "arrow/copyright").is_file():
        raise RuntimeError(f"Missing vcpkg dependency notices in {share}")
    for notice in sorted(share.glob("*/copyright")):
        shutil.copyfile(notice, notices / f"{notice.parent.name}-copyright")


def smoke_test(archive, executable, version, work):
    actual = subprocess.check_output([executable, "--version"], text=True).strip()
    if actual != f"{WORKER} {version} (VGI 3.4.0)":
        raise RuntimeError(f"Unexpected worker version: {actual}")
    config = {"extension_repository_directory": str(work / "repositories")}
    with duckdb.connect(config=config) as con:
        con.execute("""
            SET allow_extension_repositories = 'allowed';
            CREATE EXTENSION REPOSITORY query_farm WITH PREFIX 'https://duckdb-extensions.query.farm';
            INSTALL vgi FROM query_farm;
            LOAD vgi FROM query_farm;
        """)
        # database:// exercises the same VGI archive decoder as github-auto://
        # before any artifact has been uploaded. Use a fresh cache for every run.
        con.execute("SET vgi_worker_cache_dir = ?", [str(work / "workers")])
        entry = executable.relative_to(work / "test").as_posix()
        con.execute(
            "CREATE TABLE packages AS SELECT * FROM vgi_worker_package("
            "?, 'kdb', ?, entrypoint := ?)",
            [str(archive), version, entry],
        )
        con.execute(
            "ATTACH 'kdb' AS kdb (TYPE vgi, LOCATION ?, DATABASE 'sample://market')",
            [f"database://memory/main/packages/kdb?package_version={version}"],
        )
        if con.execute("SHOW TABLES FROM kdb").fetchall() != [("quotes",), ("trade",)]:
            raise RuntimeError("Failed packaged sample discovery")
        if con.execute(
            "SELECT sum(size) FROM kdb.main.trade JOIN kdb.main.quotes USING (sym)"
        ).fetchone() != (35,):
            raise RuntimeError("Failed packaged market join")
        con.execute("CREATE TEMP TABLE trades AS FROM kdb.main.trade LIMIT 0")
        con.execute(
            "COPY trades FROM 'sample://market' (FORMAT 'kdb.kdb', table_name 'trade')"
        )
        if con.execute("SELECT count(*), sum(size) FROM trades").fetchone() != (6, 35):
            raise RuntimeError("Failed packaged COPY FROM")
        if con.execute(
            "SELECT count(*) FROM kdb.main.kdb('sample://quotes')"
        ).fetchall() != [(3,)]:
            raise RuntimeError("Failed packaged quotes example")
        con.execute(
            "ATTACH 'kdb' AS market (TYPE vgi, LOCATION ?, DATABASE ?)",
            [str(executable), str(BUILD / "fixtures")],
        )
        con.execute("SET threads = 2")
        result = con.execute("SELECT count(*), sum(size) FROM market.trade").fetchall()
        if result != [(6, 27)]:
            raise RuntimeError(f"Unexpected scan: {result}")
        catalog = work / "write test"
        catalog.mkdir()
        con.execute(
            "ATTACH 'kdb' AS orders (TYPE vgi, LOCATION ?, DATABASE ?)",
            [str(executable), str(catalog)],
        )
        con.execute("CREATE TABLE orders.t (id INTEGER)")
        con.execute("INSERT INTO orders.t VALUES (42)")
        if con.execute("SELECT * FROM orders.t").fetchall() != [(42,)]:
            raise RuntimeError("Failed catalog write check")


def main():
    version = json.loads((PROJECT / "vcpkg.json").read_text())["version"]
    system = {"Darwin": "osx", "Linux": "linux"}[platform.system()]
    arch = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "x86_64"}[
        platform.machine()
    ]
    triplet = f"{'x64' if arch == 'x86_64' else arch}-{system}"
    # github-auto constructs the asset name using DuckDB's platform spelling.
    name = f"{WORKER}-v{version}-{system}_{'amd64' if arch == 'x86_64' else arch}"
    with tempfile.TemporaryDirectory(dir=BUILD) as tmp:
        work = Path(tmp)
        directory = work / name
        directory.mkdir()
        stage(directory, triplet)
        archive = work / f"{name}.tar.gz"
        # tarfile.open(path, "w:gz") sets FNAME. VGI accepts plain gzip frames only.
        with (
            archive.open("wb") as raw,
            gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz,
        ):
            with tarfile.open(
                fileobj=gz, mode="w", format=tarfile.GNU_FORMAT
            ) as output:
                output.add(directory, arcname=name)
        with tarfile.open(archive) as package:
            # github-auto requires a single executable to infer the entrypoint.
            binaries = [m.name for m in package if m.isfile() and m.mode & 0o111]
            if binaries != [f"{name}/{WORKER}"]:
                raise RuntimeError(f"Unexpected archive executables: {binaries}")
            package.extractall(work / "test", filter="data")
        smoke_test(archive, work / "test" / name / WORKER, version, work)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        dist = BUILD / "dist"
        dist.mkdir(exist_ok=True)
        (dist / f"{archive.name}.sha256").write_text(f"{digest}  {archive.name}\n")
        archive.replace(dist / archive.name)
        print(f"Verified {archive.name} ({digest})")


if __name__ == "__main__":
    main()
