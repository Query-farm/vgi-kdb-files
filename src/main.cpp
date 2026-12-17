#include "batch_log.h"
#include "catalog.h"
#include "discovery.h"
#include "dispatcher.h"
#include "opaque_seal.h"
#include "scan_plan.h"
#include "scan_stats.h"
#include <algorithm>
#include <arrow/compute/cast.h>
#include <iostream>
#include <sstream>
#include <vgi/generated/vgi_protocol_version.hpp>
#include <vgi/partition.h>
#include <vgi/worker.h>

namespace {
using namespace kdb;
static_assert(vgi::generated::VGI_PROTOCOL_VERSION == "3.4.0", "vgi-kdb-files requires VGI 3.4.0");

RangeFilters range_filters(const vgi::PushdownFilters& filters) {
    RangeFilters result;
    for (auto name : filters.filtered_columns()) {
        result[name] = [name, filters](const arrow::Scalar& lo, const arrow::Scalar& hi) {
            // DuckDB orders NaN after ordinary values, q sorts its null NaN first.
            if (clickhouse_nulls() &&
                (lo.type->id() == arrow::Type::FLOAT || lo.type->id() == arrow::Type::DOUBLE))
                return true;
            vgi::ColumnStatistics stats;
            stats.column_name = name;
            stats.has_null = !lo.is_valid;
            stats.has_not_null = hi.is_valid;
            if (lo.is_valid)
                stats.min = statistic(lo);
            if (hi.is_valid)
                stats.max = statistic(hi);
            return filters.may_match({stats});
        };
    }
    return result;
}

class Scan final : public vgi::TableProducer {
    Reader reader_;
    std::string partition_;
    std::optional<int64_t> previous_;
    std::map<std::string, std::string> metadata_;

public:
    Scan(const Location& loc, const vgi::ProcessParams& params, ReadOptions options, bool partitioned)
        : reader_(loc, params.output_schema, partition_filter(loc, params.pushdown_filters),
                  range_filters(params.pushdown_filters), std::move(options)),
          partition_(partitioned ? loc.partition : "") {}
    Batch next_batch() override {
        auto batch = reader_.next();
        if (batch && !partition_.empty() && previous_ != reader_.partition_value()) {
            // Projection may omit the partition column, but the engine needs
            // its value for every batch, including COUNT(*) and payload-only scans.
            previous_ = reader_.partition_value();
            auto key = reader_.partition_key();
            auto schema = arrow::schema({vgi::partition_field(partition_, key->type)});
            auto value = get(arrow::MakeArrayFromScalar(*key, 1));
            metadata_ = vgi::partition_metadata(schema, arrow::RecordBatch::Make(schema, 1, {value}));
        }
        return batch;
    }
    std::map<std::string, std::string> last_metadata() const override { return metadata_; }
};

enum class Source { Path, Named, Partitioned };

class Kdb final : public vgi::TableFunction {
    Source source_;
    bool named() const { return source_ != Source::Path; }
    bool partitioned() const { return source_ == Source::Partitioned; }
    WriteOptions config_;
    Location location(const auto& params, const CatalogOptions& catalog) const {
        const auto& args = params.arguments;
        auto path = args.const_string(0);
        auto name = args.const_string(1);
        require(path && (!named() || name), "kdb path and table name must not be NULL");
        auto resolved = scan_path(*path);
        Location loc;
        if (name && !catalog.root.empty() && fs::canonical(resolved) == catalog.root) {
            loc = Database(catalog.root, params.transaction_opaque_data).lookup(config_.source(*name));
            if (auto it = config_.declarations.find(*name); it != config_.declarations.end())
                loc.declared = it->second;
        } else
            loc = locate(resolved, name);
        if (auto spec = args.named_string("columns"))
            loc.declared = declare_columns(*spec);
        return loc;
    }

public:
    Kdb(Source source, const WriteOptions& opts) : source_(source), config_(opts) {}
    std::string name() const override { return partitioned() ? partition_scan : "kdb"; }
    vgi::FunctionMetadata metadata() const override {
        vgi::FunctionMetadata md;
        md.description = named() ? "Read a named kdb+ table across partitions and segments."
                                 : "Read a local kdb+ splayed directory or serialized table.";
        describe_scan(md);
        if (partitioned())
            md.partition_kind = vgi::partition_kinds::kSingleValuePartitions;
        md.projection_pushdown = true;
        md.filter_pushdown = true;
        md.auto_apply_filters = true;
        return md;
    }
    std::vector<vgi::ArgSpec> argument_specs() const override {
        std::vector<vgi::ArgSpec> args{
            vgi::ArgSpec::constant_arg("path", 0, "varchar", "Local table path or database root")};
        if (named())
            args.push_back(
                vgi::ArgSpec::constant_arg("table_name", 1, "varchar", "Table in the database"));
        args.push_back(vgi::ArgSpec::named("columns", "varchar",
                                           "Column names in output order with optional SQL types"));
        args.push_back(
            vgi::ArgSpec::named("max_repeated_objects_size", "int64",
                                "Extra bytes for repeated mapped objects per batch, 0 disables"));
        args.push_back(
            vgi::ArgSpec::named("max_rows_to_read", "int64", "Maximum rows examined, 0 disables"));
        args.push_back(
            vgi::ArgSpec::named("max_bytes_to_read", "int64", "Maximum decoded bytes, 0 disables"));
        args.push_back(vgi::ArgSpec::named("max_block_size", "int64", "Rows per scan batch"));
        args.push_back(
            vgi::ArgSpec::named("use_kdb_sort_order", "bool", "Use native s# and p# attributes"));
        return args;
    }
    Schema bind(const vgi::BindParams& params) const override {
        auto loc = location(params, CatalogOptions::from_options(params.attach_options));
        auto schema = describe(loc);
        // SQL default expressions belong to TableInfo. A plain table function
        // serves only physical values and must not repeat catalog metadata.
        auto fields = schema->fields();
        for (auto& field : fields)
            field = field->RemoveMetadata();
        if (partitioned()) {
            require(!loc.partition.empty() && !loc.declared, "expected a native kdb partition key");
            auto idx = schema->GetFieldIndex(loc.partition);
            fields.at(idx) = vgi::partition_field(loc.partition, fields.at(idx)->type());
        }
        return arrow::schema(std::move(fields));
    }
    vgi::TableCardinality cardinality(const vgi::ProcessParams& params) const override {
        // A concurrent commit can change the count before init. Never promise a maximum.
        try {
            return {estimate_rows(location(params, CatalogOptions::from_options(params.attach_options))),
                    std::nullopt};
        } catch (const std::runtime_error&) {
            // Planning may encounter a part that the scan will prune, or a
            // newly created table visible only inside the writing transaction.
            return {};
        }
    }
    bool supports_splits() const override { return named(); }

    vgi::PlanResult plan(const vgi::BindParams& bind, const vgi::PlanParams& params) const override {
        auto catalog = CatalogOptions::from_options(bind.attach_options);
        auto loc = location(bind, catalog);
        auto rows = bind.arguments.named_int64("max_rows_to_read").value_or(config_.read.max_rows);
        auto bytes = bind.arguments.named_int64("max_bytes_to_read").value_or(config_.read.max_bytes);
        return plan_parts(loc, params, rows || bytes);
    }

    std::unique_ptr<vgi::TableProducer> init(const vgi::ProcessParams& params) const override {
        const auto& args = params.arguments;
        auto opts = config_.read;
        opts.repeated_bytes =
            args.named_int64("max_repeated_objects_size").value_or(opts.repeated_bytes);
        opts.max_rows = args.named_int64("max_rows_to_read").value_or(opts.max_rows);
        opts.max_bytes = args.named_int64("max_bytes_to_read").value_or(opts.max_bytes);
        opts.block_rows = args.named_int64("max_block_size").value_or(opts.block_rows);
        opts.use_sort_order = args.named_bool("use_kdb_sort_order").value_or(opts.use_sort_order);
        opts.filter = [filters = params.pushdown_filters](const Batch& batch) {
            return filters.apply(batch);
        };
        auto catalog = CatalogOptions::from_options(params.attach_options);
        auto loc = location(params, catalog);
        auto order = config_.order_by.find(
            args.const_string(1).value_or(loc.parts.back().path.filename().string()));
        if (loc.root == catalog.root && order != config_.order_by.end())
            opts.key = order->second;
        if (supports_splits() && params.split_payloads)
            assign_parts(loc, *params.split_payloads, opts.max_rows || opts.max_bytes);
        return std::make_unique<Scan>(loc, params, std::move(opts), partitioned());
    }
};
SortKey parse_key(const std::string& spec) {
    SortKey key;
    std::istringstream columns(spec);
    for (std::string col; std::getline(columns, col, ',');) {
        auto first = col.find_first_not_of(" \t");
        require(first != std::string::npos, "empty sort column");
        col = col.substr(first, col.find_last_not_of(" \t") - first + 1);
        check_name(col);
        require(std::find(key.begin(), key.end(), col) == key.end(), "duplicate sort key");
        key.push_back(col);
    }
    require(!key.empty() && spec.back() != ',', "empty sort column");
    return key;
}

// DuckDB maps COPY fields by position. Read by native column name, then
// deliver the exact target schema (including renamed columns) to VGI.
class Import final : public vgi::TableProducer {
    Schema target_;
    Reader reader_;

public:
    Import(Location loc, const Schema& source, const Schema& target, ReadOptions options)
        : target_(target), reader_(std::move(loc), source, {}, {}, std::move(options)) {
        require(source->num_fields() == target->num_fields(),
                "COPY FROM kdb column count mismatch: source has " +
                    std::to_string(source->num_fields()) + ", target expects " +
                    std::to_string(target->num_fields()));
        for (int i = 0; i < source->num_fields(); ++i) {
            const auto& from = source->field(i);
            const auto& to = target->field(i);
            require(arrow::compute::CanCast(*from->type(), *to->type()),
                    "COPY FROM kdb cannot convert " + from->ToString() + " to " + to->ToString());
        }
    }
    Batch next_batch() override {
        auto batch = reader_.next();
        if (!batch)
            return {};
        auto columns = batch->columns();
        for (int i = 0; i < target_->num_fields(); ++i) {
            const auto& field = target_->field(i);
            auto& values = columns[i];
            if (!values->type()->Equals(field->type()))
                values = get(arrow::compute::Cast(*values, field->type()));
            require(field->nullable() || !values->null_count(),
                    "NOT NULL violated in COPY FROM column: " + field->name());
        }
        return arrow::RecordBatch::Make(target_, batch->num_rows(), std::move(columns));
    }
};

class KdbCopy final : public vgi::CopyToFunction, public vgi::CopyFromFunction {
    ReadOptions options_;

public:
    explicit KdbCopy(const ReadOptions& options) : options_(options) {}
    std::string format() const override { return "kdb"; }
    std::string handler_name() const override { return "copy_kdb"; }
    vgi::FunctionMetadata metadata() const override { return copy_metadata(); }
    std::optional<std::string> comment() const override {
        return "Import or export native kdb+ tables and partitioned databases.";
    }
    bool ordered() const override { return true; }
    std::vector<vgi::ArgSpec> argument_specs() const override {
        auto compression = vgi::ArgSpec::named("compression_method", "varchar",
                                               "Column compression: none, q, gzip, snappy, lz4, zstd");
        compression.choices = R"(["none","q","gzip","snappy","lz4","zstd"])";
        auto partition = vgi::ArgSpec::named("partition_column", "varchar",
                                             "Database partition key: date, month, year or int");
        partition.choices = R"(["date","month","year","int"])";
        auto exists = vgi::ArgSpec::named("on_exists", "varchar",
                                          "error (default) or append for compatible splayed tables");
        exists.choices = R"(["error","append"])";
        return {
            compression,
            vgi::ArgSpec::named("compression_block_size", "int64",
                                "Power of two between 4096 and 1048576")
                .with_range(4096, 1048576),
            vgi::ArgSpec::named("compression_level", "int64",
                                "0 for default, gzip 1-9, lz4 1-16, zstd 1-22")
                .with_range(0, 22),
            exists,
            vgi::ArgSpec::named("table_name", "varchar", "Table to import from or export to a database"),
            partition,
            vgi::ArgSpec::named("sort_columns", "varchar",
                                "Ascending sort columns for each input batch"),
            vgi::ArgSpec::named("native_types", "varchar", "Native q type overrides as name:type pairs"),
            vgi::ArgSpec::named("symbol_columns", "varchar",
                                "Comma-separated text columns to enumerate in the shared sym file")};
    }

    std::unique_ptr<vgi::TableProducer> open(const vgi::ProcessParams& p) const override {
        for (const auto& option : argument_specs())
            require(option.name == "table_name" || !p.arguments.named(option.name),
                    option.name + " is only valid for COPY TO");
        require(!p.arguments.named_is_null("table_name"), "COPY FROM table_name must not be NULL");
        auto name = p.arguments.named_string("table_name");
        // COPY addresses physical files, independent of the optional catalog
        // root. Named imports also check for incomplete database publications.
        auto path = scan_path(p.copy_from_path.value());
        auto loc = name ? Database(path, std::nullopt).lookup(*name) : locate(path);
        auto source = describe(loc);
        return std::make_unique<Import>(std::move(loc), source, p.output_schema, options_);
    }

    void write(const vgi::ProcessParams& p, const Batch& batch) override { BatchLog(p).append(batch); }

    int64_t close(const vgi::ProcessParams& p) override {
        auto mode = p.arguments.named_string("on_exists").value_or("error");
        require(mode == "error" || mode == "append", "on_exists must be error or append");
        WriteOptions opts;
        opts.append = mode == "append";
        opts.compression = p.arguments.named_string("compression_method").value_or("none");
        opts.block_size = p.arguments.named_int64("compression_block_size").value_or(opts.block_size);
        opts.compression_level = p.arguments.named_int64("compression_level").value_or(0);
        if (auto types = p.arguments.named_string("native_types"))
            native_columns(opts, *types);
        opts.table = p.arguments.named_string("table_name").value_or("");
        opts.partition = p.arguments.named_string("partition_column").value_or("");
        std::istringstream names(p.arguments.named_string("symbol_columns").value_or(""));
        for (std::string name; std::getline(names, name, ',');) {
            auto start = name.find_first_not_of(" \t");
            require(start != std::string::npos, "invalid symbol_columns");
            opts.symbols.insert(name.substr(start, name.find_last_not_of(" \t") - start + 1));
        }
        auto destination = p.copy_to_path.value_or("");
        require(!destination.starts_with("sample://"), "bundled kdb samples are read-only");
        auto path = user_path(destination);
        std::optional<Writer> writer;
        std::optional<Database> db;
        std::vector<int> indices;
        auto name = opts.table;
        // A standalone enumeration refers to the domain in the parent
        // directory. Publish both files in the same database transaction.
        bool shared = name.empty() &&
                      std::any_of(opts.symbols.begin(), opts.symbols.end(), [&](const auto& column) {
                          auto field = p.output_schema->GetFieldByName(column);
                          return field && field->type()->id() == arrow::Type::STRING;
                      });
        if (shared) {
            require(opts.partition.empty(), "partition_column requires table_name");
            path = fs::absolute(path);
            if (path.filename().empty())
                path = path.parent_path();
            name = path.filename().string();
            check_name(name);
            path = path.parent_path();
            check_path(path);
        }
        if (auto order = p.arguments.named_string("sort_columns")) {
            opts.copy_order = parse_key(*order);
            opts.order_by.emplace(name, opts.copy_order);
        }
        if (shared || (!name.empty() && fs::is_directory(path) && !fs::is_empty(path))) {
            require(!fs::is_symlink(path), "cannot write a kdb database through a symlink");
            db.emplace(path, vgi::opaque::random_id());
        } else
            writer.emplace(path, p.output_schema, opts);
        try {
            if (db) {
                if (opts.append) {
                    auto loc = db->lookup(name);
                    require(opts.partition.empty() || opts.partition == loc.partition,
                            "partition column mismatch");
                } else {
                    auto fields = p.output_schema->fields();
                    if (!opts.partition.empty()) {
                        auto i = p.output_schema->GetFieldIndex(opts.partition);
                        require(i >= 0, "missing partition column");
                        std::rotate(fields.begin(), fields.begin() + i, fields.begin() + i + 1);
                        if (opts.partition == "int" || opts.partition == "year")
                            fields.front() = fields.front()->WithType(
                                opts.partition == "int" ? arrow::int64() : arrow::int32());
                    }
                    for (const auto& col : opts.symbols)
                        require(p.output_schema->GetFieldIndex(col) >= 0,
                                "unknown symbol column: " + col);
                    opts.table.clear();
                    db->create(name, arrow::schema(std::move(fields)), false, opts);
                }
                auto physical = describe(db->lookup(name));
                require(physical->num_fields() == p.output_schema->num_fields(),
                        "COPY column count mismatch");
                for (const auto& field : physical->fields()) {
                    auto i = p.output_schema->GetFieldIndex(field->name());
                    require(i >= 0, "missing COPY column: " + field->name());
                    indices.push_back(i);
                }
            }
            int64_t count = 0;
            BatchLog(p).drain([&](const Batch& batch) {
                if (db)
                    db->insert(name, *get(batch->SelectColumns(indices)), opts.copy_order);
                else
                    writer->write(*batch);
                count += batch->num_rows();
            });
            if (db)
                db->finish(true);
            else
                writer->finish();
            return count;
        } catch (...) {
            if (db)
                db->finish(false);
            throw;
        }
    }
};
template <typename Worker> void configure(Worker& worker, const WriteOptions& opts, bool local_catalog) {
    vgi::CatalogModel catalog;
    catalog.name = "kdb";
    describe_catalog(catalog);
    catalog.implementation_version = KDB_WORKER_VERSION;
    catalog.supports_transactions = local_catalog;
    catalog.supports_catalog_contents = !local_catalog;
    worker.set_catalog(std::move(catalog));
    worker.register_table(std::make_shared<Kdb>(Source::Path, opts));
    worker.register_table(std::make_shared<Kdb>(Source::Named, opts));
    if (local_catalog) {
        worker.register_table(std::make_shared<Kdb>(Source::Partitioned, opts));
        worker.hide_function(partition_scan);
    }
    // VGI requires one shared handler name and option schema for both directions.
    auto copy = std::make_shared<KdbCopy>(opts.read);
    worker.register_copy_to(copy);
    worker.register_copy_from(copy);
    worker.hide_function(copy->handler_name());
}
} // namespace

void kdb::configure_database(vgi::Dispatcher& worker, const WriteOptions& options) {
    configure(worker, options, true);
}

int main(int argc, char** argv) {
    try {
        // Preserve the SDK's explicit server transports for the file functions.
        std::string_view first = argc > 1 ? argv[1] : "";
        if (argc == 2 && first == "--version") {
            std::cout << "vgi-kdb-files " << KDB_WORKER_VERSION << " (VGI "
                      << vgi::generated::VGI_PROTOCOL_VERSION << ")\n";
            return 0;
        }
        if (first == "--http" || first == "--unix" || first == "--host" || first == "--port" ||
            first == "--idle-timeout" || first.starts_with("--iroh-")) {
            vgi::Worker worker;
            configure(worker, {}, false);
            worker.run(argc, argv);
            return 0;
        }
        fs::path root;
        WriteOptions options;
        for (int i = 1; i < argc; i += 2) {
            std::string flag = argv[i];
            require(i + 1 < argc, "expected a value for " + flag);
            if (flag == "--database") {
                require(*argv[i + 1], "--database requires a path");
                root = argv[i + 1];
            } else if (flag == "--user-files-path")
                set_user_files_path(argv[i + 1]);
            else if (flag == "--schema-inference-make-columns-nullable") {
                std::string mode = argv[i + 1];
                require(mode == "0" || mode == "1",
                        "expected --schema-inference-make-columns-nullable 0 or 1");
                set_nullable_numbers(mode == "1");
            } else if (flag == "--clickhouse-nulls") {
                std::string mode = argv[i + 1];
                require(mode == "0" || mode == "1", "expected --clickhouse-nulls 0 or 1");
                set_clickhouse_nulls(mode == "1");
            } else if (flag == "--max-repeated-objects-size")
                options.read.repeated_bytes = std::stoll(argv[i + 1]);
            else if (flag == "--columns" || flag == "--table") {
                std::string spec = argv[i + 1];
                auto split = spec.find('=');
                require(split != std::string::npos, "expected name=definition");
                auto name = spec.substr(0, split), body = spec.substr(split + 1);
                check_name(name);
                if (flag == "--columns")
                    options.declarations[name] = declare_columns(body);
                else {
                    check_name(body);
                    options.aliases[name] = body;
                }
            } else if (flag == "--native-types")
                native_columns(options, argv[i + 1]);
            else if (flag == "--max-rows-to-read")
                options.read.max_rows = std::stoll(argv[i + 1]);
            else if (flag == "--max-bytes-to-read")
                options.read.max_bytes = std::stoll(argv[i + 1]);
            else if (flag == "--max-block-size")
                options.read.block_rows = std::stoll(argv[i + 1]);
            else if (flag == "--use-kdb-sort-order")
                options.read.use_sort_order = std::stoi(argv[i + 1]) != 0;
            else if (flag == "--compression")
                options.compression = argv[i + 1];
            else if (flag == "--compression-level")
                options.compression_level = std::stoll(argv[i + 1]);
            else if (flag == "--compression-block-size")
                options.block_size = std::stoll(argv[i + 1]);
            else if (flag == "--order-by") {
                std::string spec = argv[i + 1];
                auto pos = spec.find('=');
                require(pos != std::string::npos && pos > 0 && pos + 1 < spec.size(),
                        "expected --order-by table=column[,column]");
                require(options.order_by.emplace(spec.substr(0, pos), parse_key(spec.substr(pos + 1)))
                            .second,
                        "duplicate table order");
            } else if (flag == "--partition-column") {
                options.partition = argv[i + 1];
                require(options.partition == "date" || options.partition == "month" ||
                            options.partition == "year" || options.partition == "int",
                        "expected date, month, year or int");
            } else if (flag == "--symbol-column")
                options.symbols.insert(argv[i + 1]);
            else
                throw std::runtime_error("unknown database option " + flag);
        }
        serve_database(root, options);
    } catch (const std::exception& e) {
        std::cerr << "vgi-kdb-files: " << e.what() << '\n';
        return 1;
    }
}
