# File I/O scale tests

Run `make check` first. [tests/scale.py](../tests/scale.py) creates and removes separate temporary catalogs and writes a JSON report after each stage. The large example needs about 10 GiB free on the temporary volume for data, staging and a 4 GiB reserve. Keep additional space available for other processes. A small first run can use `--dense 131077 --trades 100003 --mixed 20003`.

```sh
uv run --python 3.12 --with duckdb==2.0.1 --with psutil==7.2.2 \
    python tests/scale.py --dense 268435489 --trades 10000003 \
    --mixed 1000003 --sparse --clickhouse /path/to/clickhouse \
    --report build/scale.json
```

Omit `--clickhouse` to skip external checks. The supplied binary must support [ClickHouse PR #140426](../README.md#file-interoperability-tests). Omit `--sparse` on filesystems without sparse files. Each workload can also run separately.

The runner keeps one private VGI temporary directory for the entire run. Pooled workers can outlive a DuckDB connection. Keep their temporary directory and local key available until all COPY statements finish. Changing `TMPDIR` or deleting it between workloads can prevent a second process from authenticating saved COPY state.

On macOS the following optional test uses `hdiutil` to create, mount and detach a disposable 128 MiB APFS image. It restricts available space inside that image and retries both writes after removing the padding.

```sh
uv run --python 3.12 --with duckdb==2.0.1 --with psutil==7.2.2 \
    python tests/scale.py --apfs-full --report build/scale-disk-retry.json
```

## COPY FROM results from December 17, 2026

The v0.4.0 import checks passed on Apple Silicon with DuckDB 2.0.1, VGI 3.4.0, one DuckDB thread and a 512 MB DuckDB memory limit. Run `--dense 10000000 --trades 1000000` to reproduce them.

- A single splayed directory with 10 million integer IDs loaded into a temporary DuckDB table. The row count, sum and endpoints matched the generated sequence.
- A million LZ4-compressed trades loaded from 16 date partitions. Every row matched the expected partition date, ID, symbol, nanosecond timestamp, price and nullable quantity.

## Results from December 16, 2026

All workloads below passed on an Apple M3 with 24 GiB RAM, macOS 15.6.1 and APFS. The client used DuckDB 2.0.1 with one thread, a 512 MB DuckDB memory limit and VGI 3.4.0. ClickHouse local was version 27.1.1.220. No KX runtime was used.

| Workload | What the test verified |
| --- | --- |
| Dense BIGINT | `COPY` wrote 268,435,489 consecutive IDs in a 2,147,483,928-byte column. DuckDB and ClickHouse each checked the count, sum and every ID against its position. After a 100,003-row insert, DuckDB checked all 268,535,492 IDs again. |
| LZ4 trades | Checked all six fields in 10,000,003 rows across 16 dates, including 10,007 symbols, nanosecond timestamps and nullable quantities. Ten commits added 100,030 rows. DuckDB and ClickHouse verified all 10,100,033 rows. |
| Transaction failures | Verified visibility of 100,003 uncommitted rows, then rolled back. Another 100,003-row insert had an invalid final symbol. The directory listing and SHA-256 digest of every catalog file matched the original after each operation. |
| ClickHouse writes | ClickHouse wrote 10,000,003 Zstd trades. The worker read them, appended 10,003 rows and verified every field after reopening. |
| Strings and integer lists | Wrote 1,000,003 rows per setting for plain, q, gzip, Snappy, LZ4 and Zstd. Checked every row before and after appending 10,003 more per setting. Values included UTF-8, empty and long strings, empty lists and null elements. |
| Sparse byte vector | Found the three nonzero values following 2³² zeroes with a 16,384-row scan limit. The column occupied 20 KiB on disk. This exercises 64-bit positions and filter pruning only. |
| Full destination volume | With about 10 MB free, a 3,000,003-row insert and a separate export both failed. The original 131,077 rows and file hashes survived. After freeing space, both writes passed and all 3,131,080 and 3,000,003 rows in the two tables were checked. The error surfaced as a generic C++ stream failure. |

On December 17, 2026 the partitioned test also checked planner statistics with 1,000,003 LZ4 trades. A prepared query for IDs beyond the original maximum started with an `EMPTY_RESULT` plan. It returned the correct cumulative row count after each of ten appends, ending at 100,030 matching rows. The append stage now includes those checks. A separate four-thread scan verified the counts, ID bounds, sums and null counts of the 225,019 rows in the last four partitions.

## Interpreting timings

The original ordered COPY path listed the temporary directory for each batch. Execution-scoped numbered batches reduced a local 10,000,003-row dense export from 20.37 s to 3.95 s. The reader now requests mapped ranges as needed so header and selective reads avoid requesting the entire column.

The 268,435,489-row export took 171.35 s. The full worker scan took 20.50 s and appending 100,003 rows took 26.63 s during overlapping test activity. Appends still stage the existing column. In a separate test of a same-sized consecutive-ID column, the first scan took 12.32 s and an immediate repeat took 2.13 s. These are individual observations with uncontrolled filesystem cache and host load. COPY timing includes SQL generation of the rows.

The reports sample resident memory every 100 ms. Worker RSS sums child worker processes, including mappings and potentially shared pages. It reached about 2.05 GiB during the large scan. Samples can miss brief peaks. DuckDB's memory limit applies to the client engine. Rates for failed writes use the attempted row count.

These checks leave open performance and correctness under sustained concurrent activity, datasets larger than RAM, process termination during publication and other filesystems. They do not establish crash recovery or compatibility with every KX release.
