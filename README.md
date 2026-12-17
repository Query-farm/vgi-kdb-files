# vgi-kdb-files

Read and write native kdb+ files from **DuckDB 2.0.1** with **VGI 3.4.0**. Query Farm’s C++20 worker reads local files and streams Arrow batches over stdio without a q process or KX library.

This is an independent Query Farm project. KX Systems, Inc. has no affiliation with this project and does not endorse it. kdb+ is a registered trademark of KX Systems, Inc.

The file format and SQL interface follow [ClickHouse PR #140426](https://github.com/ClickHouse/ClickHouse/pull/140426), reviewed at [959a120](https://github.com/ClickHouse/ClickHouse/tree/959a12006810d0f391dd6ec9435999ff92c25ba4/src/Storages/KDB). This is a standalone implementation. It uses VGI catalog tables, table functions, `COPY FROM` and `COPY TO`. The worker extends the pinned SDK dispatcher to serve mutable catalog metadata and transaction RPCs. See [compatibility and differences](docs/clickhouse-compatibility.md) for the mapping between ClickHouse and DuckDB.

## Quick start

Run this in DuckDB 2.0.1. VGI downloads the release for your platform, checks its SHA-256 digest and caches it locally.

```sql
SET allow_extension_repositories = 'allowed';
CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';
INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'kdb' AS kdb (
    TYPE vgi, LOCATION 'github-auto://Query-farm/vgi-kdb-files@v0.4.0',
    DATABASE 'sample://market'
);
SHOW TABLES FROM kdb;
DESCRIBE kdb.main.trade;

SELECT sym, sum(size) AS volume
FROM kdb.main.trade
GROUP BY sym ORDER BY volume DESC;
```

The bundled read-only database has two tables, `trade` and `quotes`. The six synthetic trades span two date partitions. The query returns IBM (20), MSFT (10) and ORCL (5). Join the tables to compare each trade with the quoted price.

```sql
SELECT t.date, t.sym, t.price, q.bid, q.ask
FROM kdb.main.trade AS t JOIN kdb.main.quotes AS q USING (sym)
ORDER BY t.date, t.sym, t.price;
```

The sample database and the direct file alias `sample://quotes` resolve relative to the executable and respect `--user-files-path`.

To query your own database, pass the directory in `DATABASE` and give the attachment a distinct alias.

```sql
ATTACH 'kdb' AS market (
    TYPE vgi, LOCATION 'github-auto://Query-farm/vgi-kdb-files@v0.4.0',
    DATABASE '/data/market'
);
SHOW TABLES FROM market;
```

## Manual installation

Download the archive for your system and its `.sha256` file from [GitHub Releases](https://github.com/Query-farm/vgi-kdb-files/releases).

| Archive suffix | Platform |
| --- | --- |
| `linux_amd64` | Tested on Ubuntu 24.04. Requires glibc 2.38 or later and libstdc++ with `GLIBCXX_3.4.32`. |
| `osx_arm64` | Tested on Apple Silicon with macOS 15. The binary is ad hoc signed and has not been notarized by Apple. |

On Linux, run these commands in the download directory.

```sh
archive=vgi-kdb-files-v0.4.0-linux_amd64.tar.gz
sha256sum -c "$archive.sha256"
tar -xzf "$archive"
./vgi-kdb-files-v0.4.0-linux_amd64/vgi-kdb-files --version
```

On macOS, run

```sh
archive=vgi-kdb-files-v0.4.0-osx_arm64.tar.gz
shasum -a 256 -c "$archive.sha256"
tar -xzf "$archive"
./vgi-kdb-files-v0.4.0-osx_arm64/vgi-kdb-files --version
```

Keep the extracted directory together and use the executable path in `LOCATION` in place of the GitHub URL.

## Support

Report reproducible problems on the [issue tracker](https://github.com/Query-farm/vgi-kdb-files/issues). Include the platform, worker version, DuckDB version and a minimal example using synthetic data. Support is best effort.

## Production scope

Use this release for trusted local datasets. For initial deployment, query a read-only copy using an OS account with read-only access. Test writes against a disposable copy on the destination filesystem. Keep verified backups, coordinate writers, and arrange maintenance windows for updates when readers require a consistent view. See [transaction behavior](#create-and-populate-a-multi-table-catalog) and [scale test results](docs/scale-tests.md).

Catalog writes use staging and directory exchanges. They do not provide crash recovery or snapshot isolation. If a previous publisher left a `publishing` marker, the catalog refuses further operations. Stop writers, preserve the database, all segments and the hidden staging directories, and restore a consistent backup to a fresh directory before reattaching. A missing marker does not guarantee durability after a power failure. Direct file reads bypass the catalog checks.

Compatibility testing used PeachQ, qless and the ClickHouse KDB implementation. No proprietary KX runtime was used. See the [coverage and limitations](docs/clickhouse-compatibility.md) before deploying against another writer's files.

## Build and test

Use a little-endian macOS or Linux host, a C++20 compiler, Git, Make, Ninja, Python 3, uv, autoconf, automake and vcpkg. On a fresh machine prepare vcpkg once, or point `VCPKG_ROOT` at an existing checkout.

```sh
git clone https://github.com/microsoft/vcpkg.git ../vcpkg
git -C ../vcpkg checkout 05442024c3fda64320bd25d2251cc9807b84fb6f
../vcpkg/bootstrap-vcpkg.sh -disableMetrics
export VCPKG_ROOT="$(cd ../vcpkg && pwd)"
make check
```

`make build` produces `build/vgi-kdb-files`. The Makefile uses CMake 4.2.3 to avoid a Boost.Locale configuration failure with CMake 4.5. The build pins [vgi-cpp 0.17.2](https://github.com/Query-farm/vgi-cpp/tree/v0.17.2), [vgi-rpc-cpp 0.12.1](https://github.com/Query-farm/vgi-rpc-cpp/tree/v0.12.1) and a vcpkg baseline with Arrow 23.0.1. A [local SDK patch](cmake/vgi-copy-from.patch) routes bidirectional COPY calls and streams input batches. The build applies it to a private copy with `patch`. The first build downloads and compiles dependencies. The C++ SDK is under the [Query Farm Source-Available License](https://github.com/Query-farm/vgi-cpp/blob/v0.17.2/LICENSE).

`make lint` runs VGI metadata and SQL example checks in Haybarn 2.0.1rc3. `make package` runs the test suite, bundles the worker with documentation and dependency notices, extracts the archive and tests the extracted executable against DuckDB. The archive and SHA-256 file appear in `build/dist`. The connector is licensed under the [Apache License 2.0](LICENSE). Bundled dependencies retain their own licenses in the archive’s `licenses/` directory.

## Query the example database

`make check` generates `build/fixtures`. Start DuckDB 2.0.1 in this project directory, for example with `uvx --from duckdb-cli==2.0.1 duckdb`. For other working directories use absolute paths in `LOCATION` and `DATABASE`.

```sql
SET allow_extension_repositories = 'allowed';
CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';
INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'kdb' AS market
    (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE 'build/fixtures');

SELECT version(), protocol_name, protocol_version
FROM vgi_protocols(catalog := 'market') WHERE protocol_name = 'vgi.v3';

SELECT sym, sum(size) AS volume
FROM market.main.trade
WHERE date >= DATE '2024-01-01'
GROUP BY sym ORDER BY sym NULLS LAST;
```

The version query should return `v2.0.1 | vgi.v3 | 3.4.0`. The trade query returns IBM 12, MSFT 10, ORCL 5 and a group with a null symbol and null volume.

### Attach options

`LOCATION` launches the worker. The optional `DATABASE` string opens an existing local directory as a writable catalog. Two aliases can use the same executable with different directories. Relative paths resolve from the worker's working directory or its configured `--user-files-path`.

SQL-created tables appear in the same attachment. Reattach after external schema changes. An explicit `DATABASE` takes precedence over the legacy `--database` flag.

Omit `DATABASE` to use only the table functions and COPY. Both forms of the table function also work with an attached database.

```sql
SELECT * FROM market.main.kdb('build/fixtures/keyed') ORDER BY id;
SELECT count(*) FROM market.main.kdb('build/fixtures', 'trade');
SELECT * FROM market.main.kdb('build/fixtures', 'trade',
    columns := 'size BIGINT, sym', max_block_size := 1024)
WHERE size > 5;
```

The optional `columns` argument selects and orders physical or partition columns. Leave a type off to infer it, or give a DuckDB type for a checked Arrow cast. This also lets you supply a type for an untyped empty array. In an attachment, use `--table prices=trade --columns prices=sym,size:bigint` to expose a second name and layout for an existing table. The original table remains available. Inserts through an alias require every physical and partition column. The worker reorders the fields and checks each conversion before publication.

## Create and populate a multi-table catalog

Create an empty directory with `mkdir -p build/orders-db`. After loading VGI, run the following in DuckDB. This example uses a fresh directory, and the tables persist across connections.

```sql
ATTACH 'kdb' AS orders
    (TYPE vgi,
     LOCATION './build/vgi-kdb-files --partition-column date --symbol-column sym --compression lz4 --order-by trade=sym,ts',
     DATABASE 'build/orders-db');

BEGIN;
CREATE TABLE orders.trade (date DATE, sym VARCHAR, ts BIGINT, qty BIGINT);
INSERT INTO orders.trade VALUES
    ('2026-01-01', 'IBM', 1, 5),
    ('2026-01-01', 'IBM', 2, 7),
    ('2026-01-02', 'MSFT', 1, 10);
CREATE TABLE orders.totals AS
    SELECT sym, sum(qty)::BIGINT AS qty FROM orders.trade GROUP BY sym;
COMMIT;

SHOW TABLES FROM orders;
SELECT sym, qty FROM orders.totals ORDER BY sym;

BEGIN;
INSERT INTO orders.trade VALUES ('2026-01-02', 'MSFT', 2, 99) RETURNING *;
ROLLBACK;
SELECT count(*) FROM orders.trade;
```

The catalog lists `totals` and `trade`. The totals are IBM 12 and MSFT 10. The last query returns 3. The files are native kdb+ splayed tables. The two tables share one symbol domain, and only `trade` has date partitions.

The following options apply to new tables made with SQL. Existing tables supply their own column types, symbol domains, partition scheme and compression. You can reattach without creation options.

| Worker argument | Effect |
| --- | --- |
| `--partition-column date` | Partition new tables containing the named column. Place it first. Accepted keys are `date` DATE, `month` DATE on the first of a month, `year` INTEGER and `int` BIGINT. Other tables are splayed at the root. |
| `--symbol-column sym` | Enumerate this VARCHAR column over the database's `sym` file. Repeat the flag for multiple column names. SQL NULL is supported. Empty strings and embedded NUL bytes are rejected. Ordinary VARCHAR columns store char vectors and allow empty strings. Lists of symbols get a per-column `##` domain. |
| `--native-types side:char,gid:guid` | Choose an explicit q type for a SQL field. Supported names are `char`, `guid`, `month`, `date`, `datetime`, `timestamp`, `timespan`, `minute`, `second` and `time`. |
| `--compression lz4` | Choose `none`, `q`, `gzip`, `snappy`, `lz4` or `zstd`. The optional `--compression-level` and `--compression-block-size` flags have the same ranges as COPY below. |

The optional `--order-by trade=sym,ts` applies to inserts into that table through this attachment, including existing tables. Repeat it for each ordered table and supply it again when reattaching. Each incoming batch is stably sorted within each partition. The first new key must be at least the existing last key, including at batch boundaries. Use physical numeric, temporal or enumerated symbol keys. For large inputs, order the source SELECT by those columns with NULLS FIRST. Symbols compare by text bytes, with nulls first. On a new table the first key receives the native sorted attribute. An append without a declared key clears a sorted attribute if the new values break the order. Other indexes are removed on append.

New catalog tables can include SQL defaults and unnamed `NOT NULL` constraints. DuckDB evaluates the defaults, and the worker checks required columns before writing. The hidden `.vgi-kdb-columns` file retains this SQL metadata and the types of nested arrays when no row carries a type.

### Transactions and file ownership

- `CREATE TABLE`, `CREATE TABLE IF NOT EXISTS`, CTAS, `INSERT INTO`, `INSERT … SELECT` and `INSERT … RETURNING` use DuckDB transactions. Changes are visible to the writing transaction. Other attachments see the committed files. A conflicting catalog commit fails so the client can retry the transaction.
- For partitioned inserts, the worker logs incoming Arrow batches in the VGI temporary directory until DuckDB finishes reading the statement's input. This lets `INSERT INTO t SELECT * FROM t` read each original partition once. Allow temporary disk space for the input batches. The worker replays them in order at statement finalization and clears interrupted writes on rollback. Unpartitioned inserts skip this log.
- The worker stages affected tables or partitions and symbol files under a private `.vgi-kdb-tx-*` directory. Allow space for uncompressed working copies. It compresses modified columns at commit, swaps complete directories under an advisory database lock, and discards staged changes on rollback. The hidden `.vgi-kdb-version` tracks commits. Hidden `.vgi-kdb-schema-*` directories retain the native column layout for partitioned tables, including empty ones.
- This is local file storage without crash recovery or snapshot isolation. A scan can cross a commit. Avoid external writers and concurrent COPY into the database. Each change is staged on the destination filesystem before publication. Separate volumes for `par.txt` segments are supported. Appends require atomic directory exchange, available on APFS and on Linux filesystems supporting `RENAME_EXCHANGE`. HFS+ rejects that operation. New partitions use the q partition number modulo the number of segments in `par.txt` order. When a partition already has several segments, inserts append to its first path in lexical order.
- Serialized single-file tables and serialized columns are read-only. The worker refuses a partition with a physical column shadowed by the partition key, mismatched column layouts, unsupported column metadata, generated columns and constraints other than unnamed `NOT NULL`. UPDATE, DELETE, DROP, ALTER and destructive table replacement are unsupported.

## Import with COPY FROM

After the quick start, import the bundled trades into DuckDB.

```sql
CREATE TEMP TABLE trades (date DATE, sym VARCHAR, size BIGINT, price DOUBLE);
COPY trades FROM 'sample://market' (FORMAT 'kdb.kdb', table_name 'trade');
SELECT count(*), sum(size) FROM trades;
```

The result is six rows and 35 shares. Use the same syntax with a local database directory. For a single serialized file or splayed table directory, omit `table_name`.

```sql
CREATE TEMP TABLE quotes (sym VARCHAR, bid DOUBLE, ask DOUBLE);
COPY quotes FROM '/data/market/quotes' (FORMAT 'kdb.kdb');
```

The format prefix is the attachment alias. The source and destination must have the same number of columns. DuckDB loads them by position, including the partition key first for a partitioned table. The reader streams Arrow batches and checks type conversions. The current VGI extension reads committed files for COPY. The destination participates in DuckDB transactions. To include staged writes from the current transaction, reorder columns or filter rows, use `INSERT INTO … SELECT` from the attached catalog. Options other than `table_name` apply only to exports.

## Export with COPY TO

Choose a destination under an existing directory. The format prefix is the attach alias. This example creates native date partitions, one `sym` domain and LZ4-compressed columns.

```sql
COPY (SELECT * FROM market.main.trade)
TO 'build/example-hdb'
(FORMAT 'market.kdb', table_name 'trade', partition_column 'date',
 symbol_columns 'sym', compression_method 'lz4');

SELECT * FROM market.main.kdb('build/example-hdb', 'trade') ORDER BY ALL;
```

Omit `table_name` to produce a single splayed directory. Appending requires explicit opt-in.

```sql
COPY (SELECT 1 AS id, 'first' AS label)
TO 'build/example-table' (FORMAT 'market.kdb');
COPY (SELECT 2 AS id, 'second' AS label)
TO 'build/example-table' (FORMAT 'market.kdb', on_exists 'append');
SELECT * FROM market.main.kdb('build/example-table') ORDER BY id;
```

- `table_name` creates a table in a new or existing database. Use it with `partition_column` for partitioned exports. Multiple exports can share the same root and symbol domain. An existing empty directory is accepted.
- `symbol_columns 'sym,tags'` enumerates scalar VARCHAR columns over the database's `sym` file and VARCHAR lists locally over their `##` files. For a standalone splay the shared domain is in its parent directory. `native_types 'side:char,gid:guid'` accepts the same overrides as the CLI.
- `sort_columns 'sym,ts'` applies the same stable ordering and boundary checks as `--order-by`. Supply it for every ordered export, including append.
- Partition keys are `date` (DATE), `month` (first-of-month DATE), `year` (integer, 0–9999), or `int` (nonnegative integer through INT64_MAX). Four-digit numeric directories alone identify years. When an explicit `int` key would look like a year, or a partitioned export is empty, the worker saves a hidden schema directory to preserve the declared key. Other q readers still infer four-digit directories as years.
- `compression_method` accepts `none` (default), `q` (q IPC), `gzip` (zlib), `snappy`, `lz4` or `zstd`. Set `compression_block_size` to a power of two from 4,096 to 1,048,576 bytes (default 131,072). Set `compression_level` to 0 for defaults (gzip 6, LZ4 9, Zstandard 3) or choose 1–9 for gzip, 1–16 for LZ4, or 1–22 for Zstandard.
- `on_exists 'append'` appends to compatible splayed tables, including compressed columns and symbol domains. Named database exports map fields by name. Standalone appends require matching column order and compatible types. The worker rejects unexpected files and serialized tables. Allow space for the staged copy of the table and the VGI execution log. Publication uses an exclusive rename for creation and atomic directory exchange for append. Writers coordinate through an advisory lock on the database or parent directory. Avoid external writers or concurrent schema changes. There is no crash recovery or transaction spanning multiple COPY statements.

The tested VGI extension can retain an earlier COPY handler when the same alias is detached and attached to another worker in one connection. Use a fresh alias or connection when changing COPY destinations or worker arguments.

## Scan settings

DuckDB controls scan concurrency with `SET threads = 4`. You can change it between queries on the same attachment. Both partitioned catalog tables and `kdb(root, table)` use the current setting. Use SQL `ORDER BY` when result order matters. A row or byte budget forces one reader so the limit applies across the table.

| Named argument of `kdb(...)` | Worker flag | Default and meaning |
| --- | --- | --- |
| `max_block_size` | `--max-block-size` | 8,192 rows per batch |
| `max_rows_to_read` | `--max-rows-to-read` | 0 for unlimited rows after partition and range pruning |
| `max_bytes_to_read` | `--max-bytes-to-read` | 0 for unlimited decoded Arrow bytes |
| `max_repeated_objects_size` | `--max-repeated-objects-size` | 1 GiB extra mapped payload per column and batch beyond the arena size. Zero disables this limit. |
| `use_kdb_sort_order` | `--use-kdb-sort-order` | SQL `true` or CLI `1`. Set to `false` or `0` to ignore attributes and sort keys during scans. |

### Partition planning

For native date, month, year and integer partitions, an attached table advertises `SINGLE_VALUE_PARTITIONS`. Each batch identifies its partition even when the query omits the key. This lets DuckDB choose a partitioned aggregate for eligible serial scans.

Native partitioned catalog tables use VGI filtered scan planning by default. The worker can rule out an entire scan before binding its reader. The split planner also checks the predicates available at execution and schedules one split per matching physical part. Multiple segments can share the same key. The plan includes exact key and range assignments, per-part row estimates where available, and up to 512 splits per page. Each split checks the partition list and attached catalog version at startup. Concurrent file changes still lack snapshot isolation.

The named `kdb(root, table)` function also supports parallel splits. An unpartitioned file stays on one reader. Catalog tables with explicit `--columns` declarations use the serial path. Parallel catalog scans require the VGI optimizer and multi-branch scans, both enabled by default on the tested build. DuckDB can display a single-arm `UNION` above the scan and use hash aggregation in this mode.

To inspect the actual schedule after loading VGI and building the fixtures, run

```sql
ATTACH 'kdb' AS parallel_market
    (TYPE vgi, LOCATION './build/vgi-kdb-files', DATABASE 'build/fixtures');
SET threads = 4;
CALL enable_logging(level := 'debug');
SELECT count(*) FROM parallel_market.trade;
SELECT sum(size) FROM parallel_market.trade WHERE date = DATE '2024-01-02';
SELECT message FROM duckdb_logs() WHERE type = 'VGI'
    AND (message LIKE '%scan.plan,%' OR message LIKE '%table_function.init_local,%');
CALL disable_logging();
```

The first query schedules two splits and the date filter reduces the second to one. The VGI plan reports the available parallelism in `max_workers`. DuckDB chooses how many readers to start within its thread budget. Each `table_function.init_local` event identifies a reader.

## What DuckDB can plan

Both the catalog and `kdb(...)` report an estimated row count for splayed tables. For example, `EXPLAIN SELECT id FROM market.many` shows about 20,001 rows with the fixtures. The worker reads each part's `.d` and checks its first physical vector. It uses the logical file length for plain and sorted vectors, or the header count for indexed vectors. This may require decompressing blocks containing metadata, including in partitions later skipped by a filter. Flat serialized tables and unavailable counts leave the estimate unknown.

The estimate covers the whole table before filtering. Concurrent or uncommitted writes can change the count visible to a scan, so the worker leaves the hard row maximum unset.

**Attached catalog tables** also report minimum and maximum partition keys and bounds for eligible sorted (`s#`) numeric, boolean and temporal columns. DuckDB can use these to eliminate impossible scans. With the example database, the following query produces `EMPTY_RESULT` because the last partition is January 2, 2024.

```sql
EXPLAIN SELECT sym FROM market.trade WHERE date >= DATE '2025-01-01';
```

The worker checks the endpoints in every partition and segment, searching past leading nulls when necessary. It trusts native sort attributes. Use `--use-kdb-sort-order 0` if those attributes may be inaccurate. A missing, unsorted, empty, all-null or incompatible vector prevents a table-wide bound for that column. Declared column layouts, symbol domains, lists and parted indexes do not contribute physical bounds. Disabling nullable number inference also disables physical bounds.

VGI fetches fresh catalog bounds in the requesting transaction, including staged changes. This costs additional metadata reads during planning. The worker holds a shared lock while reading the bounds, and releases it before execution. There is no snapshot across planning and execution. Avoid concurrent external writers.

**Direct `kdb(...)` calls** retain execution-time partition, sorted range and parted index pruning. DuckDB can reuse a prepared file-function plan after files change, so the worker withholds planner bounds on that path. Use the catalog table for prepared queries that need to see uncommitted inserts. Look for `Filters` inside a VGI scan in `EXPLAIN` to see which predicates reached the worker.

## Formats and limits

Readers handle splayed tables, serialized ordinary and keyed tables, partitions, `par.txt` segments, legacy and current symbol enumerations, typed lists and mapped `#`/ `##` lists. The newest partition supplies the schema. Projected scans open the leading physical column for row count plus requested columns. VGI predicates can skip partitions, bisect sorted (`s#`) ranges and skip equal-value groups using parted (`p#`) indexes. The worker evaluates pushed filters before decoding projected payloads, using cheaper column predicates to skip rows for more expensive ones. DuckDB handles remaining SQL predicates. Plain columns use memory mapping. Compressed columns decompress by block. Serialized objects and symbol domains are loaded whole. Mapped lists have a 128 MiB expansion budget per column per batch and a limit of 17 vector levels including the outermost vector. VARCHAR consumes a vector level when stored as a string.

| q input | SQL type | SQL NULL |
| --- | --- | --- |
| boolean, byte | BOOLEAN, UTINYINT | No distinct null |
| short, int, long | SMALLINT, INTEGER, BIGINT | Signed minimum |
| real, float | FLOAT, DOUBLE | NaN |
| guid | VARCHAR, canonical hexadecimal | All zero bytes |
| char, symbol, enumeration | VARCHAR | Space for char, empty symbol or null index for symbols |
| char vector in a list | VARCHAR | Empty string stays empty |
| timestamp, datetime | TIMESTAMP_NS, TIMESTAMP_MS | Signed minimum, NaN |
| month, date | DATE | Signed minimum |
| timespan | BIGINT, nanoseconds | Signed minimum |
| minute, second, time | TIME | Signed minimum |
| homogeneous nested vectors | SQL lists | Element nulls follow the scalar mapping |

Timestamps use the q epoch of 2000-01-01 and retain nanoseconds. Out-of-range dates, timestamps and times fail. Text must be UTF-8. Mixed lists, dictionaries inside cells, encrypted files and kdb+ 2 formats are unsupported. As with q, row skipping relies on valid sorted and parted attributes. The worker validates the group boundaries in a parted index.

CREATE and COPY accept the listed primitive numeric types, DATE, timestamps, millisecond-aligned TIME, VARCHAR and homogeneous nested lists. TINYINT widens to short, USMALLINT to int, and UINTEGER and UBIGINT to long. Overflow is rejected. SQL types determine the new q type. For example, BIGINT produces a long, and ordinary VARCHAR produces a char vector. Use `--symbol-column` for CREATE or `symbol_columns` for COPY for nullable strings with nonempty, NUL-free symbol names. By default, null vectors, null booleans, null bytes and non-null values that collide with q null sentinels fail explicitly.

For a ClickHouse-style mapping, attach with `--clickhouse-nulls 1`. Float NaN, zero GUID, space char and empty symbol read as their native values. On write, null booleans, bytes and strings map to false, zero and empty strings. A non-null signed minimum becomes the next representable value. Out-of-range temporal reads are clamped to the supported calendar, timestamp or clock range. Null lists are still rejected. Add `--schema-inference-make-columns-nullable 0` to read missing numbers and temporal values as SQL zero or Unix epoch equivalents. This disables sort pruning because the converted null may move in the ordering.

Run the worker locally with trusted paths and databases. The `DATABASE` option selects a catalog root. Queries can access other paths permitted by the worker's OS account, and `par.txt` may reference external segment directories. Add `--user-files-path /absolute/allowed` to resolve relative paths under that directory and reject paths outside it, including the attached database, COPY targets and external segments. The worker checks canonical paths. It assumes the directory tree is trusted and stable during the operation.

## Verification

- `make check` runs Catch2 and the DuckDB 2.0.1 subprocess suite, including the assertions in `vgi-worker.json`. The suite loads the signed Query Farm extension and checks the advertised protocol. Tested builds include `a94777f6cb` on macOS arm64 and `9773130dde` on Linux x86-64.
- To include the cross-filesystem test, set `VGI_KDB_TEST_VOLUME` to a writable directory on a second filesystem that supports directory exchange. The test looks for `/dev/shm` by default.
- `make sanitize` runs the native tests with AddressSanitizer and UndefinedBehaviorSanitizer.
- The [opt-in scale tests](docs/scale-tests.md) check large files, all six compression modes, two-way ClickHouse exchange, rollback, 64-bit offsets and disk-full recovery.
- For the optional independent check against [qless fixtures](https://github.com/picoDoc/qless/tree/74065a2414a5c9f11bdabb3eda2339f40d7f6079/qless/testdata), run the following after building. An independent decoder checks 45,000 values across three directories, then checks all 90,000 values after INSERT doubles both tables in a temporary copy.

```sh
git clone https://github.com/picoDoc/qless.git build/qless
git -C build/qless checkout 74065a2414a5c9f11bdabb3eda2339f40d7f6079
uv run --with duckdb==2.0.1 python tests/compare_qless.py build/qless/qless/testdata
```

### File interoperability tests

After `make check`, run [tests/interop.py](tests/interop.py) with any combination of the three flags below. The script uses disposable databases. It only runs the explicitly supplied executables and never searches for a system `q`. These tools are separate test dependencies. The worker itself does not require them or a proprietary KX installation.

```sh
uv run --python 3.12 --with duckdb==2.0.1 --with ./build/qless \
    python tests/interop.py --qless \
    --peachq /path/to/peachq/q \
    --clickhouse /path/to/clickhouse
```

- Use the qless checkout above for `--qless`. This runs the library's own reader on worker-created files. Omit `--with ./build/qless` when skipping that check.
- For `--peachq`, we built [PeachQ v0.94.20261216](https://github.com/peachq-org/peachq/tree/6829921a28ef811b44be688b198d2e727452881c) with `make q` and made `libzstd.1.dylib` available beside the executable on macOS. This revision uses the [Business Source License 1.1](https://github.com/peachq-org/peachq/blob/6829921a28ef811b44be688b198d2e727452881c/LICENSE). We used it for non-production testing only.
- For `--clickhouse`, use a ClickHouse binary containing [PR #140426](https://github.com/ClickHouse/ClickHouse/pull/140426). The tested macOS arm64 binary was 27.1.1.220 from the [build report for commit 959a120](https://s3.amazonaws.com/clickhouse-test-reports/praktika.html?PR=140426&sha=959a12006810d0f391dd6ec9435999ff92c25ba4&name_0=PR&name_1=Build%20%28arm_darwin%29). The tests run `clickhouse local` with an isolated data directory.

See [tested file layouts and limitations](docs/clickhouse-compatibility.md#independent-file-exchange).
