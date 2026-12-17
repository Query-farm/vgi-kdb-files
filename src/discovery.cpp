#include "discovery.h"
#include "files.h"
#include <nlohmann/json.hpp>
#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

namespace kdb {
namespace {
using nlohmann::json;

fs::path binary_directory() {
#ifdef __APPLE__
    uint32_t length = 0;
    _NSGetExecutablePath(nullptr, &length);
    std::vector<char> buffer(length);
    require(_NSGetExecutablePath(buffer.data(), &length) == 0, "cannot locate packaged kdb samples");
    return fs::canonical(buffer.data()).parent_path();
#else
    return fs::canonical("/proc/self/exe").parent_path();
#endif
}
} // namespace

fs::path scan_path(const std::string& path) {
    // Only the two documented, read-only examples get resolved relative to
    // the executable. Both still go through --user-files-path enforcement.
    if (path == "sample://market")
        return user_path(binary_directory() / "samples/market");
    if (path == "sample://quotes")
        return user_path(binary_directory() / "samples/quotes");
    return user_path(path);
}

namespace {
const json examples = json::array({
    {{"description", "Rank symbols by traded volume across both sample dates."},
     {"sql", "SELECT sym, sum(size) AS volume FROM kdb.main.kdb('sample://market', 'trade') GROUP BY "
             "sym ORDER BY volume DESC"}},
    {{"description", "Read only the January 3 partition and calculate the value of each trade."},
     {"sql", "SELECT sym, size * price AS value_traded FROM kdb.main.kdb('sample://market', 'trade') "
             "WHERE date = DATE '2024-01-03' ORDER BY sym"}},
    {{"description", "Find the widest bid-ask spread in the serialized quotes table."},
     {"sql", "SELECT sym, ask - bid AS spread FROM kdb.main.kdb('sample://quotes') ORDER BY spread DESC "
             "LIMIT 1"}},
    {{"description", "Compare each symbol's highest trade price with its quoted ask."},
     {"sql",
      "SELECT sym, max(price) AS high, ask FROM kdb.main.kdb('sample://market', 'trade') AS t JOIN "
      "kdb.main.kdb('sample://quotes') AS q USING (sym) GROUP BY sym, ask ORDER BY sym"}},
});
const json tasks = json::array({
    {{"name", "volume_by_symbol"},
     {"prompt", "Using the bundled kdb+ trades, rank symbols by total volume, highest first. Return the "
                "symbol and the number of shares."}},
    {{"name", "daily_trade_value"},
     {"prompt", "What was the total value traded on January 3, 2024 in the bundled market database?"}},
    {{"name", "widest_spread"},
     {"prompt", "Which stock in the sample quotes has the widest bid-ask spread? Give its symbol and "
                "the spread."}},
    {{"name", "daily_volume"},
     {"prompt", "How many shares changed hands each day in the sample trades? List each date and its "
                "total, in date order."}},
    {{"name", "trades_above_bid"},
     {"prompt", "Which sample symbols traded above their quoted bid? List each qualifying symbol once "
                "in alphabetical order."}},
});
const auto keywords =
    R"(["kdb+", "kdb", "q", "splayed tables", "market data", "tick data", "time series", "partitions", "HDB"])";
} // namespace

void describe_catalog(vgi::CatalogModel& catalog) {
    catalog.source_url = "https://github.com/Query-farm/vgi-kdb-files";
    catalog.comment = "Query local kdb+ files, join trades across date partitions and export DuckDB "
                      "results as native splayed tables.";
    catalog.tags = {
        {"vgi.title", "kdb+ Files"},
        {"vgi.subtitle",
         "Read and write local kdb+ tables and partitioned databases without a running q process."},
        {"vgi.author", "Query Farm"},
        {"vgi.copyright", "Copyright 2026 Query Farm LLC"},
        {"vgi.license", "LicenseRef-Query-Farm-Source-Available-1.0"},
        {"vgi.source_url", catalog.source_url},
        {"vgi.support_contact", catalog.source_url + "/issues"},
        {"vgi.support_policy_url", catalog.source_url + "#support"},
        {"vgi.keywords", keywords},
        {"vgi.doc_md", R"(## Query local kdb+ files

The release includes six synthetic trades across two dates and a serialized quotes table. The examples read these files locally on macOS 15 or later on Apple Silicon and on Linux x86-64 with glibc 2.38 and GLIBCXX_3.4.32.

Replace `'sample://market'` with a database directory and `'trade'` with a table name. To browse every table instead, add `DATABASE '/data/market'` to the ATTACH options and run `SHOW TABLES FROM kdb`. Use `SET threads` to control scan concurrency.

Create tables and insert rows in an attached database or export with `COPY`. Coordinate writers and keep backups. Catalog transactions support rollback but lack crash recovery and snapshot isolation. See the [deployment guide](https://github.com/Query-farm/vgi-kdb-files#production-scope) and the [ClickHouse file format implementation](https://github.com/ClickHouse/ClickHouse/pull/140426).)"},
        {"vgi.doc_llm",
         "Read trusted local files on the worker's filesystem. Use kdb.main.kdb('sample://market', "
         "'trade') for the bundled trades (date, sym, size, price) and kdb.main.kdb('sample://quotes') "
         "for the quotes (sym, bid, ask). For real data, supply a file or splayed table path, or a "
         "database directory and a table name. Discover columns with DESCRIBE SELECT. The optional "
         "DATABASE attach option exposes tables in main and enables CREATE TABLE and INSERT. Use "
         "read-only filesystem permissions for read-only access. Only write when requested."},
        {"vgi.agent_test_tasks", tasks.dump()},
        {"vgi.example_queries", examples.dump()},
        {"vgi.executable_examples", examples.dump()},
    };

    auto& schema = catalog.schema("main");
    schema.comment =
        "Scan local kdb+ files, query tables from an attached database and export native tables.";
    schema.tags = {
        {"domain", "market data"},
        {"vgi.title", "Native kdb+ tables"},
        {"vgi.keywords", keywords},
        {"vgi.doc_md",
         "## Local tables\n\nFilter on the partition column to skip dates.\n\nRead individual files by "
         "path, or attach a database directory with `DATABASE` and query its tables by name."},
        {"vgi.doc_llm",
         "Use the one-argument kdb function for one file or splayed directory. Pass a database root and "
         "table name for partitioned data. The kdb COPY format writes native tables."},
        {"vgi.categories",
         R"([{"name":"read","title":"Read files","description":"Scan native kdb+ files and partitioned tables."}])"},
        {"vgi.example_queries", examples.dump()},
    };
}

// DuckDB shares function tags across overloads, so document both signatures together.
void describe_scan(vgi::FunctionMetadata& md) {
    const std::string docs =
        "Supply a serialized file or splayed table directory, or pass a database root and a table name. "
        "Filter on the partition column to skip unrelated dates. The sample market database contains "
        "the trade table.";
    md.tags = {
        {"vgi.title", "Scan a kdb+ table"},
        {"vgi.keywords", keywords},
        {"vgi.category", "read"},
        {"vgi.doc_md", docs + " Use `DESCRIBE SELECT` to discover the columns of your own file."},
        {"vgi.doc_llm", docs + " Paths must be constants. Output names and types depend on the input."},
        {"vgi.example_queries", examples.dump()},
        {"vgi.result_dynamic_columns_md", R"(### Sample trade table

| Name | Type | Description |
| --- | --- | --- |
| date | DATE | Day from the partition directory. |
| sym | VARCHAR | Stock symbol. |
| size | BIGINT | Number of shares traded. |
| price | DOUBLE | Trade price per share. |

### Sample quotes file

| Name | Type | Description |
| --- | --- | --- |
| sym | VARCHAR | Stock symbol. |
| bid | DOUBLE | Price offered by the buyer. |
| ask | DOUBLE | Price requested by the seller. |)"}};
}

vgi::FunctionMetadata copy_metadata() {
    vgi::FunctionMetadata md;
    md.description = "Write a DuckDB query to a native kdb+ table using COPY TO.";
    md.tags = {
        {"vgi.title", "Export a kdb+ table"},
        {"vgi.keywords", keywords},
        {"vgi.doc_md",
         R"(Use the COPY format to create a splayed directory. To create a partitioned database, supply both `table_name` and `partition_column`.

```sql
COPY (SELECT 1 AS id) TO 'new_table' (FORMAT 'kdb.kdb');
```)"},
        {"vgi.example_queries",
         R"json([{"description":"Export the sample quotes to a new quotes_export directory.","sql":"COPY (SELECT * FROM kdb.main.kdb('sample://quotes')) TO 'quotes_export' (FORMAT 'kdb.kdb')"}])json"},
        {"vgi.doc_llm", "COPY TO handler. Use FORMAT 'kdb.kdb' with a new local destination. Existing "
                        "tables require explicit on_exists 'append'. Use COPY syntax only. This handler "
                        "cannot be queried with SELECT."},
    };
    return md;
}
} // namespace kdb
