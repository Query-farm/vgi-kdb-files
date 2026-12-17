#pragma once
#include "kdb.h"

namespace vgi {
class Dispatcher;
}
namespace kdb {
void configure_database(vgi::Dispatcher& worker, const WriteOptions& options);

// Each RPC may reach a different process, or share one with another attachment.
struct CatalogOptions {
    fs::path root;
    bool read_only = false;
    static CatalogOptions from_options(const Batch& options);
};

using TransactionId = std::optional<std::string>;

// One DuckDB transaction can use a different worker process for every RPC.
class Database {
public:
    Database(fs::path root, const TransactionId& id);
    int64_t version() const;
    std::set<std::string> tables() const;
    TableBounds bounds(const std::string& name, bool use_sort_order) const;
    Location lookup(const std::string& name) const;
    bool create(const std::string& name, const Schema& schema, bool if_absent,
                const WriteOptions& options = {});
    void insert(const std::string& name, const arrow::RecordBatch& batch, const SortKey& order = {});
    void finish(bool commit);

private:
    fs::path root_, stage_;
    void prepare();
    Location resolve(const std::string& name) const;
};

fs::path partition_path(const fs::path& root, const std::string& key, const fs::path& table);
void validate_partition_key(const fs::path& root, const std::string& key);
void publish_standalone(const fs::path& root, const fs::path& stage);
void publish_path(const fs::path& stage, const fs::path& target, bool replace);
void compress_staged(const fs::path& stage);
void append_rows(const Location& table, const fs::path& stage, const arrow::RecordBatch& batch,
                 const SortKey& order = {});
void serve_database(const fs::path& root, const WriteOptions& options);
} // namespace kdb
