# ClickHouse KDB compatibility

This comparison covers the [KDB storage engine and table function in PR 140426](https://github.com/ClickHouse/ClickHouse/pull/140426) at [959a120](https://github.com/ClickHouse/ClickHouse/tree/959a12006810d0f391dd6ec9435999ff92c25ba4/src/Storages/KDB). The worker exposes the file operations through DuckDB 2.0.1 and VGI 3.4.0. The [README](../README.md) includes runnable examples and installation instructions.

## SQL and file operations

| ClickHouse feature | DuckDB equivalent | Representative regression tests |
| --- | --- | --- |
| Read a path, database table, or serialized keyed table | `kdb(path)`, `kdb(root, table)`, [`DATABASE` attach option](../README.md#attach-options) | `test_discovery`, `test_manifest`, `test_legacy_layout`, `test_attach_isolation`, `test_attach_without_database` |
| Explicit schema, column subset, or another table name over the same files | `columns := 'size BIGINT, sym'`, `--columns`, `--table` | `test_declared_columns_and_alias`, `test_untyped_empty_array` |
| Create and populate multiple tables | `CREATE TABLE`, CTAS, `INSERT INTO`, `INSERT … SELECT` and `RETURNING` | `test_writable_catalog`, `test_reference_market_example`, `test_partitioned_self_insert` |
| Import native tables into DuckDB | `COPY … FROM` streams native files and database tables into an existing table by position | `test_copy_from`, `test_copy_from_serialized_and_empty`, `test_copy_from_failures_no_partial_insert` |
| Write using the table function | `COPY … TO` with a VGI format, optional `table_name` and explicit append | `test_copy_into_existing_database`, `test_copy_append_compressed_and_empty` |
| Partition and segment routing | Date, month, year and integer directories, virtual key, `par.txt` segments and q modulo placement | `test_create_partitioned_catalog`, `test_empty_partitioned_export`, `test_segmented_inserts`, `test_segment_across_filesystems` |
| Symbols, lists and primitive types | Shared domains, legacy 32-bit and modern 64-bit indices, typed vectors and nested mapped arrays with local domains | `test_list_domain_export`, `test_every_primitive_and_nulls`, `test_nested_arrays_and_defaults`, `test_native_type_overrides` |
| Nulls, sentinels and infinities | Strict SQL defaults, optional `--clickhouse-nulls 1` and `--schema-inference-make-columns-nullable 0` | `test_clickhouse_nulls`, `test_null_defaults`, `test_no_partial_write` |
| Per-block compression | q IPC, gzip, Snappy, LZ4 and Zstandard with native headers and inherited settings | `test_compression`, `test_compression_settings_and_inheritance`, Catch2 block tests |
| Sorted writes and reads | Stable sort by partition and batch with `--order-by` or `sort_columns`. Binary range pruning and parted group selection on `s#` and `p#` | `test_ordered_appends`, `test_ordered_copy`, `test_multi_column_sort_pruning`, `test_sorted_and_parted_pruning` |
| Projection and early filtering | DuckDB and VGI pushdown, partition selection and sparse reads of surviving rows | `test_projection_and_filters`, `test_partition_pruning`, `test_several_early_predicates` |
| Splayed table row counts | VGI reports the sum of physical part counts as a planner estimate for catalogs and table functions. Serialized tables leave it unknown. | `test_file_cardinality`, C++ header, index and codec tests |
| DuckDB planner bounds | [Catalog statistics](../README.md#what-duckdb-can-plan) combine partition keys and compatible sorted vectors across segments. VGI requests fresh bounds for the current transaction. | `test_catalog_column_statistics`, `test_statistics_transaction_and_prepared_statement`, `test_statistics_external_replacement`, `test_compressed_statistics_and_opt_out` |
| Read limits, parallelism and local file boundaries | Row, byte, expansion and batch limits, VGI scan splits scheduled by DuckDB (`SET threads`) and `--user-files-path` | `test_read_limits_and_prefilter`, `test_duckdb_threads`, `test_parallel_partitions`, `test_confined_files` |
| [Partition planning](../README.md#partition-planning) | Filtered catalog branches, single-value batches, paginated splits, exact identity keys and range boundaries across segments | `test_split_plans`, `test_paged_partition_plan`, `test_partition_aggregate_segments`, C++ scan plan tests |
| Write failures and concurrent inserts | Staged files, advisory locks, version checks and VGI commit or rollback | `test_catalog_rollback`, `test_concurrent_catalog_commits`, Catch2 publication tests |

The test names refer to [DuckDB integration tests](../tests/sql.py) and [native C++ tests](../tests/test.cpp). An [independent fixture comparison](../tests/compare_qless.py) checks existing files and their contents after appending.

## Independent file exchange

The [interoperability suite](../tests/interop.py) passed against the following implementations on Apple Silicon macOS with DuckDB 2.0.1 and VGI 3.4.0. See the [rerun instructions](../README.md#file-interoperability-tests). No proprietary KX runtime was used. These results cover the cases below, without establishing compatibility with every KX version or running the full upstream ClickHouse test harness.

| Implementation | Files checked |
| --- | --- |
| [ClickHouse local 27.1.1.220, PR #140426](https://github.com/ClickHouse/ClickHouse/tree/959a12006810d0f391dd6ec9435999ff92c25ba4/src/Storages/KDB) | ClickHouse wrote sorted, date-partitioned trades. The worker compared every row and exported a second database. Both writers appended to the other's files, extending a symbol domain, an existing partition and a new partition. Each original writer then read the result. Separate checks covered nested arrays, text lists and local symbol dictionaries. |
| [PeachQ 0.94](https://github.com/peachq-org/peachq/tree/6829921a28ef811b44be688b198d2e727452881c) | The worker checked 17 scalar types and nulls in splayed, serialized and keyed tables. PeachQ checked scalar exports, newly written tables and appends to its own files with typed lists, mapped vectors, short and long strings and enumerated symbols. |
| [qless 0.1.0](https://github.com/picoDoc/qless) | The Python reader compared every value in four columns across 4,099 rows after export and 4,100 after append. The text column uses fixed six-character strings to match the reader's supported layout. |

For both ClickHouse and PeachQ, the suite exchanges 4,099-row tables in plain, q IPC, gzip, Snappy, LZ4 and Zstandard modes. For each compressed case it checks the block directory to confirm that a multi-block column actually uses the requested codec. It compares the decoded values after reopening the files in separate processes.

## Differences that matter to callers

- **SQL expressions and metadata.** The catalog preserves SQL defaults and unnamed `NOT NULL`. The tested DuckDB VGI extension rejects writes to tables with generated columns. Calculate stored expressions in `INSERT … SELECT` or CTAS. Use a DuckDB view for computed aliases. `--table` creates a table alias only. Use `DETACH` to remove a catalog from a session. There is no worker-side DROP, ALTER, UPDATE or DELETE.
- **Types.** A GUID is canonical VARCHAR, q timespan is a signed nanosecond BIGINT, and native times use DuckDB TIME. For SQL types without a unique q equivalent, specify the native type during creation. Calendar bounds and string validity follow DuckDB and Arrow. The worker uses checked Arrow casts and requires UTF-8 text. Declare a new catalog partition column first. Null lists and heterogeneous q cells are unsupported.
- **Planning.** DuckDB chooses which predicates reach VGI. Filters that stay in DuckDB cannot skip file reads. Each worker process caches its symbol domains. Parallelism is across partitions and segments. One unpartitioned table runs as a single scan. Limits count rows examined after pruning and Arrow bytes decoded within a scan. The expansion guard also has an independent 128 MiB per-column working limit.
- **File ownership.** SQL table creation writes an empty layout, with hidden metadata when needed. Native table files survive detachment. Transactional inserts stage whole affected partitions, so a failed transaction can undo more than one block. COPY publishes independently at statement close. Rebuilding staged files also allows removal of stale attributes from compressed columns. Atomic publication needs directory exchange. There is no durable recovery log or snapshot isolation.
- **Server integration.** ClickHouse-specific grammar, settings for enabling the engine, FILE grants, row policies, replicated metadata and its optimizer are outside a local VGI subprocess. Use OS permissions, a trusted directory and `--user-files-path` for local access control.
