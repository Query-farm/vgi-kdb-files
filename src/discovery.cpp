#include "discovery.h"
#include "files.h"
#include <arrow/util/key_value_metadata.h>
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
        return user_path(binary_directory() / "samples/market/quotes");
    return user_path(path);
}

namespace {
const json examples = json::array({
    {{"description", "Rank symbols by traded volume across both sample dates."},
     {"sql", "SELECT sym, sum(size) AS volume FROM kdb.main.trade GROUP BY "
             "sym ORDER BY volume DESC"}},
    {{"description", "Read only the January 3 partition and calculate the value of each trade."},
     {"sql", "SELECT sym, size * price AS value_traded FROM kdb.main.trade "
             "WHERE date = DATE '2024-01-03' ORDER BY sym"}},
    {{"description", "Find the widest bid-ask spread in the serialized quotes table."},
     {"sql", "SELECT sym, ask - bid AS spread FROM kdb.main.quotes ORDER BY spread DESC "
             "LIMIT 1"}},
    {{"description", "Compare each symbol's highest trade price with its quoted ask."},
     {"sql", "SELECT sym, max(price) AS high, ask FROM kdb.main.trade AS t JOIN "
             "kdb.main.quotes AS q USING (sym) GROUP BY sym, ask ORDER BY sym"}},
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
        {"vgi.license", "Apache-2.0"},
        {"vgi.source_url", catalog.source_url},
        {"vgi.support_contact", catalog.source_url + "/issues"},
        {"vgi.support_policy_url", catalog.source_url + "#support"},
        {"vgi.keywords", keywords},
        {"vgi.doc_md", R"(## Query local kdb+ files

Attach the bundled read-only database with `DATABASE 'sample://market'`. It contains six synthetic trades across two dates and three quotes. Browse the catalog and join its tables.

```sql
SHOW TABLES FROM kdb;
DESCRIBE kdb.main.trade;
```

To query your files, change the ATTACH option to `DATABASE '/data/market'` and use the table names from `SHOW TABLES FROM kdb`. Use `SET threads` to control scan concurrency.

Use the kdb COPY format to import or export native tables. In a local database directory you can also create tables and insert rows. Coordinate writers and keep backups. Catalog transactions support rollback but lack crash recovery and snapshot isolation. See the [deployment guide](https://github.com/Query-farm/vgi-kdb-files#production-scope) and the [ClickHouse file format implementation](https://github.com/ClickHouse/ClickHouse/pull/140426).)"},
        {"vgi.doc_llm",
         "Use SHOW TABLES FROM kdb and DESCRIBE kdb.main.trade to inspect the attached catalog. "
         "DATABASE 'sample://market' exposes read-only kdb.main.trade (date, sym, size, price) and "
         "kdb.main.quotes (sym, bid, ask). For trusted local files, set DATABASE to the directory "
         "or use kdb.main.kdb(path). Use COPY FROM to import and COPY TO to export. "
         "Only write when requested."},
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
         "table name for partitioned data. The kdb COPY format imports and exports native tables."},
        {"vgi.categories",
         R"([{"name":"read","title":"Read files","description":"Scan native kdb+ files and partitioned tables."}])"},
        {"vgi.example_queries", examples.dump()},
    };
}

// These descriptions apply only to the packaged files. A user's database
// can contain tables with the same names and entirely different meanings.
void describe_sample(vgi::CatalogTable& table) {
    const bool trade = table.name == "trade";
    if (!trade && table.name != "quotes")
        return;
    table.comment = trade ? "One synthetic stock trade per row across two trading days."
                          : "A synthetic bid and ask for each of three stock symbols.";
    table.tags = {
        {"domain", "market data"},
        {"vgi.category", "read"},
        {"vgi.keywords", keywords},
        {"vgi.doc_md", trade ? "The date comes from the partition directory. Multiply price by size to "
                               "calculate the value of a trade in dollars."
                             : "Subtract the bid from the ask to calculate the spread in dollars per "
                               "share. Join to trades by symbol."},
        {"vgi.doc_llm", trade ? "Filter date to prune partitions. Sum size by sym for volume. Several "
                                "trades can share the same date and symbol."
                              : "This read-only snapshot has one bid and ask per sym. It has no "
                                "timestamp. Join on sym for a reference price."},
        {"vgi.example_queries", trade ? json::array({examples[0], examples[1]}).dump()
                                      : json::array({examples[2], examples[3]}).dump()},
    };
    static const std::map<std::string, std::string> comments{
        {"sym", "Stock symbol used to join trades to quotes."},
        {"date", "Trading day from the partition directory."},
        {"size", "Number of shares traded."},
        {"price", "Trade price in dollars per share."},
        {"bid", "Buyer's bid in dollars per share."},
        {"ask", "Seller's ask in dollars per share."},
    };
    auto fields = table.columns->fields();
    for (auto& field : fields) {
        if (auto it = comments.find(field->name()); it != comments.end())
            field = field->WithMetadata(arrow::key_value_metadata({"comment"}, {it->second}));
    }
    table.columns = arrow::schema(std::move(fields));
}

// DuckDB shares function tags across overloads, so document both signatures together.
void describe_scan(vgi::FunctionMetadata& md) {
    static const json file_examples = json::array({
        {{"description", "Read a serialized file directly."},
         {"sql", "SELECT sym, ask - bid AS spread FROM kdb.main.kdb('sample://quotes') ORDER BY sym"}},
        {{"description", "Read a named partitioned table directly."},
         {"sql", "SELECT date, sum(size) AS volume FROM kdb.main.kdb('sample://market', 'trade') GROUP "
                 "BY date ORDER BY date"}},
    });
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
        {"vgi.example_queries", file_examples.dump()},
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
    md.description = "Import native kdb+ tables into DuckDB or export queries to kdb+ files.";
    md.tags = {
        {"vgi.title", "Import and export kdb+ tables"},
        {"vgi.keywords", keywords},
        {"vgi.doc_md",
         R"(Use `COPY FROM` to load an existing table by column position. Specify `table_name` for a database directory. Omit it for a single serialized file or splayed table. All other options apply only to `COPY TO`.

```sql
CREATE TEMP TABLE trades AS FROM kdb.main.trade LIMIT 0;
COPY trades FROM 'sample://market' (FORMAT 'kdb.kdb', table_name 'trade');
COPY trades TO 'trades_export' (FORMAT 'kdb.kdb');
```)"},
        {"vgi.example_queries",
         R"json([{"description":"Import both days of trades into a temporary DuckDB table.","sql":"CREATE TEMP TABLE trades AS FROM kdb.main.trade LIMIT 0;\nCOPY trades FROM 'sample://market' (FORMAT 'kdb.kdb', table_name 'trade')"},{"description":"Export the attached quotes to a new directory.","sql":"COPY kdb.main.quotes TO 'quotes_export' (FORMAT 'kdb.kdb')"}])json"},
        {"vgi.doc_llm",
         "Use FORMAT 'kdb.kdb' with COPY FROM or COPY TO. Import into an existing table "
         "in source column order. Set table_name for a database directory. Export to a new path "
         "or request on_exists 'append' explicitly."},
    };
    return md;
}
} // namespace kdb
