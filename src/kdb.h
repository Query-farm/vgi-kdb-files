#pragma once

#include "files.h"
#include <arrow/api.h>
#include <functional>
#include <map>
#include <optional>
#include <set>

namespace kdb {
// Select one convention for all scans, filters and writes in an attachment.
void set_clickhouse_nulls(bool enabled);
void set_nullable_numbers(bool enabled);
bool nullable_numbers();
bool clickhouse_nulls();
using Schema = std::shared_ptr<arrow::Schema>;
using Type = std::shared_ptr<arrow::DataType>;
using Batch = std::shared_ptr<arrow::RecordBatch>;
using Domains = std::map<fs::path, std::vector<std::string>>;
constexpr int64_t epoch_days = 10957; // 2000-01-01 relative to 1970-01-01
constexpr int64_t epoch_ns = epoch_days * 86400000000000LL;

// Keep the physical schema of an empty partitioned table outside the
// namespace of native partitions, without inventing a partition value.
inline fs::path schema_directory(const std::string& key) {
    return ".vgi-kdb-schema-" + key;
}
struct Part {
    fs::path path;
    int64_t value = 0;
};
struct Location {
    fs::path root;
    std::string partition;
    std::vector<Part> parts;
    fs::path domain_overlay{};
    Schema declared{};
    int64_t catalog_version = 0;
    std::shared_ptr<arrow::Scalar> key(int64_t value) const;
};

std::set<std::string> discover(const fs::path& database);
Location locate(fs::path path, const std::optional<std::string>& table = std::nullopt);
// One-element arrays keep the same comparison and conversion rules as the reader.
struct ColumnBounds {
    std::shared_ptr<arrow::Array> min, max;
    bool has_null;
};
using TableBounds = std::map<std::string, ColumnBounds>;
TableBounds column_bounds(const Location& location, bool use_sort_order);
std::optional<int64_t> estimate_part_rows(const Part& part, const std::string& partition);
std::optional<int64_t> estimate_rows(const Location& location);
Schema describe(const Location& location, bool strict = false);

// Return false only when the entire inclusive range can be excluded.
using RangeFilter = std::function<bool(const arrow::Scalar&, const arrow::Scalar&)>;
using RangeFilters = std::map<std::string, RangeFilter>;

using SortKey = std::vector<std::string>;
struct ReadOptions {
    int64_t repeated_bytes = 1LL << 30;
    int64_t max_rows = 0, max_bytes = 0, block_rows = 8192;
    bool use_sort_order = true;
    SortKey key;
    std::function<Batch(const Batch&)> filter;
};

// A scan retains only the current partition and the shared symbol domains.
class Reader {
public:
    Reader(Location location, Schema projection, std::function<bool(int64_t)> keep = {},
           RangeFilters filters = {}, ReadOptions options = {});
    ~Reader();
    Batch next();
    // Valid after next() yields a batch. A batch never spans two parts.
    int64_t partition_value() const { return location_.parts.at(index_).value; }
    std::shared_ptr<arrow::Scalar> partition_key() const { return location_.key(partition_value()); }

private:
    struct OpenPart;
    Location location_;
    Schema projection_;
    std::function<bool(int64_t)> keep_;
    RangeFilters filters_;
    ReadOptions options_;
    uint64_t scanned_ = 0, bytes_read_ = 0;
    Domains domains_;
    size_t index_ = 0;
    std::unique_ptr<OpenPart> open_;
};

inline constexpr auto schema_hints = ".vgi-kdb-columns";
Type native_type(const Type& type);
struct WriteOptions {
    bool append = false;
    bool catalog = false;
    ReadOptions read;
    std::shared_ptr<arrow::Field> partition_field;
    std::string table, partition;
    std::string compression = "none";
    int64_t block_size = 131072, compression_level = 0;
    std::set<std::string> symbols;
    SortKey copy_order;
    std::map<std::string, SortKey> order_by;
    std::map<std::string, Schema> declarations;
    std::map<std::string, std::string> aliases;
    std::map<std::string, unsigned> native;
    std::string source(const std::string& name) const {
        auto it = aliases.find(name);
        return it == aliases.end() ? name : it->second;
    }
};

Schema declare_columns(const std::string& spec);
void native_columns(WriteOptions& opts, const std::string& spec);

class Writer {
public:
    Writer(fs::path target, Schema schema, WriteOptions options = {});
    ~Writer();
    void write(const arrow::RecordBatch& batch);
    void finish();

private:
    struct State;
    std::unique_ptr<State> state_;
};
} // namespace kdb
