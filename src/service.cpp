#include "batch_log.h"
#include "catalog.h"
#include "discovery.h"
#include "dispatcher.h"
#include "methods.h"
#include "scan_plan.h"
#include "scan_stats.h"
#include "wire.h"
#include <algorithm>
#include <arrow/compute/initialize.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/api.h>
#include <vgi/constraints.h>
#include <vgi/generated/vgi_protocol_names.hpp>
#include <vgi/generated/vgi_protocol_schemas.hpp>
#include <vgi/generated/vgi_protocol_version.hpp>
#include <vgi/partition.h>
#include <vgi/table_in_out.h>
#include <vgi_rpc/server.h>

namespace kdb {
CatalogOptions CatalogOptions::from_options(const Batch& options) {
    CatalogOptions config;
    if (!options)
        return config;
    require(options->num_rows() == 1, "invalid kdb ATTACH options");
    if (auto path = vgi::wire::get_optional_string(options, "database")) {
        auto root = scan_path(*path);
        config.read_only = *path == "sample://market";
        require(fs::is_directory(root), "DATABASE must be an existing directory: " + *path);
        config.root = fs::canonical(root);
    }
    return config;
}

namespace {
namespace wire = vgi::wire;
namespace gen = vgi::generated;
using vgi_rpc::Result;
using Request = const vgi_rpc::Request&;
using Context = vgi_rpc::CallContext&;

Result reply(const Batch& batch) {
    return Result::value(wire::ResultBuilder(vgi::envelope_schema())
                             .set_binary("result", wire::encode_ipc(batch))
                             .finish());
}

// The catalog cache normally keeps stats until a version bump. A transaction
// can change its view before commit, and external file replacements have no
// version bump. Set the TTL on the inner IPC batch, even for an empty reply.
Result statistics_reply(const std::vector<vgi::ColumnStatistics>& stats) {
    auto batch = stats.empty() ? get(arrow::RecordBatch::MakeEmpty(arrow::schema({})))
                               : wire::decode_ipc(vgi::serialize_column_statistics(stats));
    auto out = get(arrow::io::BufferOutputStream::Create());
    auto writer = get(arrow::ipc::MakeStreamWriter(out, batch->schema()));
    check(writer->WriteRecordBatch(*batch, arrow::key_value_metadata({"cache_max_age_seconds"}, {"0"})));
    check(writer->Close());
    return Result::value(wire::ResultBuilder(vgi::envelope_schema())
                             .set_binary("result", get(out->Finish())->ToString())
                             .finish());
}

template <class Scalar>
Batch replace(const Batch& batch, const std::string& name, const Scalar& scalar) {
    int i = batch->schema()->GetFieldIndex(name);
    require(i >= 0, "missing VGI field " + name);
    return get(
        batch->SetColumn(i, batch->schema()->field(i), get(arrow::MakeArrayFromScalar(scalar, 1))));
}

Schema table_schema(const Batch& request) {
    auto columns = wire::decode_schema(wire::get_binary(request, "columns"));
    auto fields = columns->fields();
    for (auto& bytes : wire::get_binary_list(request, "constraint_definitions")) {
        auto def = wire::decode_ipc(bytes);
        require(def && def->num_rows() == 1 && def->schema()->Equals(*gen::ConstraintDefinitionSchema()),
                "invalid kdb constraint definition");
        require(wire::get_enum(def, "kind") == "NOT_NULL" &&
                    !wire::get_optional_string(def, "declared_name"),
                "only unnamed NOT NULL constraints are supported for kdb tables");
        auto paths = std::static_pointer_cast<arrow::ListArray>(def->GetColumnByName("column_paths"));
        auto columns_in_key = std::static_pointer_cast<arrow::ListArray>(paths->value_slice(0));
        require(columns_in_key->length() == 1 && columns_in_key->value_length(0) == 1,
                "NOT NULL requires one top-level column");
        auto column =
            std::static_pointer_cast<arrow::StringArray>(columns_in_key->value_slice(0))->GetString(0);
        int i = columns->GetFieldIndex(column);
        require(i >= 0, "missing NOT NULL column: " + column);
        fields[i] = fields[i]->WithNullable(false);
    }
    return arrow::schema(std::move(fields));
}

std::vector<std::string> constraints(const std::string& name, const Schema& schema) {
    std::vector<std::string> records;
    for (const auto& field : schema->fields()) {
        if (field->nullable())
            continue;
        vgi::ConstraintRecordSpec spec;
        spec.table = name;
        spec.schema_path = {"main"};
        spec.id = "not_null:" + field->name();
        spec.columns = {{field->name()}};
        spec.enforcement = vgi::ConstraintEnforcement::Enforced;
        spec.validation = vgi::ConstraintValidation::AllRows;
        records.push_back(vgi::constraint_record(spec));
    }
    return records;
}

// The pinned SDK supplies attach_options directly for function calls. Its
// catalog callbacks only receive the echoed stdio attachment. The last field
// of Dispatcher::seal_attachment is the same typed options batch, as base64 IPC.
CatalogOptions catalog_options(const Batch& request) {
    auto handle = wire::get_binary(request, "attach_opaque_data");
    auto sep = handle.rfind('\0');
    require(handle.starts_with(std::string_view("kdb\0", 4)) &&
                std::count(handle.begin(), handle.end(), '\0') == 4 && sep + 1 < handle.size(),
            "invalid kdb attachment");
    auto options = wire::decode_ipc(wire::base64_decode(handle.substr(sep + 1)));
    require(options && options->GetColumnByName("database"), "missing kdb ATTACH options");
    return CatalogOptions::from_options(options);
}

Database attached_database(const CatalogOptions& config, const TransactionId& id) {
    require(!config.root.empty(), "attach with DATABASE to access catalog tables");
    return Database(config.root, id);
}

class Insert final : public vgi::TableInOutFunction {
    WriteOptions options_;
    bool partitioned_;
    static bool returning(const vgi::Arguments& args) {
        auto options = std::dynamic_pointer_cast<arrow::BinaryArray>(args.named("write_options"));
        require(options && options->length() && !options->IsNull(0), "missing INSERT write options");
        auto mode = wire::get_string(wire::decode_ipc(options->GetString(0)), "result_mode");
        require(mode == "count" || mode == "rows", "unsupported INSERT result mode");
        return mode == "rows";
    }

    void append(Database& db, const std::string& name, const Batch& rows) const {
        auto target = options_.source(name);
        auto batch = rows;
        if (auto it = options_.declarations.find(name); it != options_.declarations.end()) {
            auto physical = describe(db.lookup(target));
            std::vector<int> indices;
            for (const auto& field : physical->fields()) {
                auto index = it->second->GetFieldIndex(field->name());
                require(index >= 0, "INSERT requires all physical columns: " + field->name());
                indices.push_back(index);
            }
            batch = get(rows->SelectColumns(indices));
        }
        auto ordered = options_.order_by.find(name);
        db.insert(target, *batch, ordered == options_.order_by.end() ? SortKey{} : ordered->second);
    }

public:
    Insert(const WriteOptions& opts, bool partitioned) : options_(opts), partitioned_(partitioned) {}
    static std::string handler_name(bool partitioned) {
        return partitioned ? "kdb_partition_insert" : "kdb_insert";
    }
    std::string name() const override { return handler_name(partitioned_); }
    vgi::FunctionMetadata metadata() const override { return {}; }
    std::vector<vgi::ArgSpec> argument_specs() const override {
        return {vgi::ArgSpec::constant_arg("table_name", 0, "varchar"),
                vgi::ArgSpec::named("write_options", "blob")};
    }
    Schema bind(const vgi::BindParams& p) const override {
        return returning(p.arguments) ? p.input_schema
                                      : arrow::schema({arrow::field("count", arrow::int64(), false)});
    }
    std::vector<vgi::EmittedBatch> process(const vgi::ProcessParams& p,
                                           const Batch& rows) const override {
        bool emit = returning(p.arguments);
        // An INSERT ... SELECT can read this same table. Changing the staged
        // partitions before the last split opens would change its input view.
        if (partitioned_)
            BatchLog::insert(p).append(rows);
        else {
            auto db = attached_database(CatalogOptions::from_options(p.attach_options),
                                        p.transaction_opaque_data);
            append(db, p.arguments.const_string(0).value_or(""), rows);
        }
        if (emit)
            return {rows};
        return {arrow::RecordBatch::Make(
            p.output_schema, 1,
            {get(arrow::MakeArrayFromScalar(arrow::Int64Scalar(rows->num_rows()), 1))})};
    }
    bool has_finish() const override { return partitioned_; }
    std::vector<vgi::EmittedBatch> finish(const vgi::ProcessParams& p) const override {
        auto db =
            attached_database(CatalogOptions::from_options(p.attach_options), p.transaction_opaque_data);
        auto name = p.arguments.const_string(0).value_or("");
        BatchLog::insert(p).drain([&](const Batch& batch) { append(db, name, batch); });
        return {};
    }
};

std::string scan_arguments(const std::vector<std::string>& args) {
    arrow::ArrayVector arrays;
    for (const auto& arg : args)
        arrays.push_back(get(arrow::MakeArrayFromScalar(arrow::StringScalar(arg), 1)));
    return vgi::serialize_scan_arguments(arrays);
}

std::string handler(const std::string& name, const std::vector<std::string>& args) {
    return wire::encode_ipc(wire::ResultBuilder(gen::ScanFunctionResultSchema())
                                .set_string("function_name", name)
                                .set_string_list("schema_path", {"main"})
                                .set_binary("arguments", scan_arguments(args))
                                .set_string_list("required_extensions", {})
                                .finish());
}

// The SDK's static catalog freezes the table list at ATTACH. Use its generated
// VGI 3.4 service and function dispatch, with live filesystem metadata instead.
class Service final : public vgi::Dispatcher {
    WriteOptions options_;

    static Database database(const Batch& request, const CatalogOptions& config) {
        return attached_database(config, wire::get_optional_binary(request, "transaction_opaque_data"));
    }
    static Database database(Request r) { return database(r.batch(), catalog_options(r.batch())); }
    std::vector<vgi::ColumnStatistics> table_statistics(const Database& db,
                                                        const std::string& name) const {
        std::vector<vgi::ColumnStatistics> statistics;
        if (!options_.declarations.contains(name)) {
            auto ranges = db.bounds(options_.source(name), options_.read.use_sort_order);
            for (auto& [column, bounds] : ranges) {
                vgi::ColumnStatistics st;
                st.column_name = column;
                st.min = statistic(*get(bounds.min->GetScalar(0)));
                st.max = statistic(*get(bounds.max->GetScalar(0)));
                st.has_null = bounds.has_null;
                if (st.min && st.max)
                    statistics.push_back(std::move(st));
            }
        }
        return statistics;
    }
    bool filtered_planning(const Location& loc) const {
        return !loc.partition.empty() && !loc.declared && !options_.read.max_rows &&
               !options_.read.max_bytes;
    }
    std::string table_info(const Database& db, const std::string& name,
                           const CatalogOptions& config) const {
        auto loc = db.lookup(options_.source(name));
        if (auto it = options_.declarations.find(name); it != options_.declarations.end())
            loc.declared = it->second;
        bool splayed = fs::is_directory(loc.parts.back().path);
        bool writable = !config.read_only && splayed;
        vgi::CatalogTable table;
        table.name = name;
        table.columns = describe(loc);
        if (config.read_only)
            describe_sample(table);
        auto& schema = table.columns;
        bool partitioned = !loc.partition.empty() && !loc.declared;
        if (partitioned) {
            int i = schema->GetFieldIndex(loc.partition);
            auto field = schema->field(i);
            auto md = field->metadata() ? field->metadata()->Copy()
                                        : std::make_shared<arrow::KeyValueMetadata>();
            check(md->Set(vgi::kPartitionColumnKey, "true"));
            schema = get(schema->SetField(i, field->WithMetadata(md)));
        }
        auto info = wire::ResultBuilder(gen::TableInfoSchema());
        if (table.comment)
            info.set_string("comment", *table.comment);
        if (filtered_planning(loc))
            info.set_null("scan_function").set_string("scan_planning", vgi::kScanPlanningFiltered);
        else
            info.set_binary("scan_function",
                            handler(partitioned ? partition_scan : "kdb", {config.root.string(), name}))
                .set_string("scan_planning", vgi::kScanPlanningBind);
        info.set_string("name", name)
            .set_string_list("schema_path", {"main"})
            .set_binary("columns", wire::encode_schema(schema))
            .set_binary_list("constraints", constraints(name, schema))
            .set_bool("supports_column_statistics", splayed && !loc.declared)
            .set_string_map("tags", table.tags)
            .set_string_list_list_list("required_filters", {});
        if (writable) {
            info.set_string_map("write_result_modes", {{"insert", "rows"}})
                .set_binary("insert_function",
                            handler(Insert::handler_name(!loc.partition.empty()), {name}));
        } else
            info.set_string_map("write_result_modes", {});
        return wire::encode_ipc(info.fill_defaults().finish());
    }
    Result list(Request r, bool all) {
        std::string method = all ? "catalog_schema_contents_tables" : "catalog_table_get";
        auto path = wire::get_schema_path(r.batch(), all ? "path" : "schema_path");
        std::vector<std::string> items;
        auto config = catalog_options(r.batch());
        if (path == vgi::SchemaPath{"main"} && !config.root.empty()) {
            auto db = database(r.batch(), config);
            auto names = db.tables();
            for (auto& [alias, target] : options_.aliases) {
                require(!names.contains(alias), "kdb alias shadows a table: " + alias);
                if (names.contains(target))
                    names.insert(alias);
            }
            if (all) {
                for (const auto& name : names)
                    items.push_back(table_info(db, name, config));
            } else {
                auto name = wire::get_string(r.batch(), "name");
                if (names.contains(name))
                    items.push_back(table_info(db, name, config));
            }
        }
        return reply(wire::ResultBuilder(vgi::payload_schema_of(method))
                         .set_binary_list("items", items)
                         .finish());
    }
    void refresh_count(Request r) {
        // A zero count suppresses later lookups, including CREATE followed by
        // a lookup within the same transaction. Unknown is a positive estimate.
        auto& tables = catalog().schema("main").tables;
        auto config = catalog_options(r.batch());
        tables.resize(
            config.root.empty() ? 0 : std::max<size_t>(1, database(r.batch(), config).tables().size()));
    }

public:
    Service(const fs::path& root, WriteOptions options) : options_(std::move(options)) {
        configure_database(*this, options_);
        catalog().attach_options = {
            {"database", "Local database directory or sample://market for the read-only example catalog",
             arrow::utf8(),
             root.empty() ? nullptr
                          : get(arrow::MakeArrayFromScalar(arrow::StringScalar(root.string()), 1))}};
        for (bool partitioned : {false, true}) {
            auto insert = std::make_shared<Insert>(options_, partitioned);
            register_table_in_out(insert);
            hide_function(insert->name());
        }
    }

    Result catalog_attach(Request r, Context c) override {
        auto result = Dispatcher::catalog_attach(r, c);
        auto payload = wire::get_ipc(result.annotated_batch().batch, "result");
        auto config = catalog_options(payload);
        if (config.root.empty() || config.read_only)
            return reply(replace(payload, "supports_transactions", arrow::BooleanScalar(false)));
        auto attach = wire::get_ipc(r.batch(), "request");
        vgi::CatalogCapabilityProfiles available{{vgi::CONSTRAINT_RECORDS_READ},
                                                 {vgi::CONSTRAINT_CREATE},
                                                 {vgi::CONSTRAINT_ENFORCE},
                                                 {"vgi.transaction.ddl.v1"}};
        auto offered =
            vgi::client_catalog_offer(wire::get_optional_binary(attach, "client_capabilities"));
        auto selected = vgi::select_catalog_capabilities(available, offered);
        payload = replace(payload, "catalog_capabilities",
                          arrow::BinaryScalar(vgi::encode_catalog_capabilities(available)));
        payload = replace(payload, "selected_capabilities",
                          arrow::BinaryScalar(vgi::encode_catalog_capabilities(selected)));
        payload = replace(payload, "catalog_version_frozen", arrow::BooleanScalar(false));
        return reply(replace(payload, "catalog_version",
                             arrow::Int64Scalar(attached_database(config, std::nullopt).version())));
    }
    Result catalog_version(Request r, Context) override {
        auto config = catalog_options(r.batch());
        return reply(
            wire::ResultBuilder(vgi::payload_schema_of("catalog_version"))
                .set_int64("version", config.root.empty() ? 0 : database(r.batch(), config).version())
                .finish());
    }
    Result catalog_schemas(Request r, Context c) override {
        refresh_count(r);
        return Dispatcher::catalog_schemas(r, c);
    }
    Result catalog_schema_get(Request r, Context c) override {
        refresh_count(r);
        return Dispatcher::catalog_schema_get(r, c);
    }
    Result catalog_table_get(Request r, Context) override { return list(r, false); }
    Result catalog_schema_contents_tables(Request r, Context) override { return list(r, true); }

    // Only catalog scans rebind these bounds when a prepared statement runs.
    // Direct kdb(...) calls keep range pruning in the execution-time reader.
    Result catalog_table_column_statistics_get(Request r, Context) override {
        require(wire::get_schema_path(r.batch()) == vgi::SchemaPath{"main"}, "expected schema main");
        auto name = wire::get_string(r.batch(), "name");
        return statistics_reply(table_statistics(database(r), name));
    }

    Result catalog_table_scan_branches_get(Request r, Context) override {
        require(wire::get_schema_path(r.batch()) == vgi::SchemaPath{"main"}, "expected schema main");
        auto name = wire::get_string(r.batch(), "name");
        auto config = catalog_options(r.batch());
        auto db = database(r.batch(), config);
        auto loc = db.lookup(options_.source(name));
        if (auto it = options_.declarations.find(name); it != options_.declarations.end())
            loc.declared = it->second;
        auto response = [](std::vector<std::string> branches) {
            return reply(wire::ResultBuilder(gen::ScanBranchesResultSchema())
                             .set_binary_list("branches", branches)
                             .set_string_list("required_extensions", {})
                             .finish());
        };
        // Redirect to one split-capable worker function. The engine binds it
        // after predicate collection, avoiding one UNION arm per partition.
        auto branch = wire::ResultBuilder(gen::ScanBranchSchema());
        auto raw = wire::get_optional_binary(r.batch(), "pushdown_filters");
        if (filtered_planning(loc) && raw && !raw->empty()) {
            vgi::ScanPlanningFilters filters(*raw, describe(loc));
            auto keep = partition_filter(loc, filters.decode());
            if (keep && std::none_of(loc.parts.begin(), loc.parts.end(),
                                     [&](const Part& part) { return keep(part.value); }))
                return response({});
            auto stats = table_statistics(db, name);
            if (!stats.empty())
                branch.set_binary("column_statistics", vgi::serialize_column_statistics(stats));
        }
        branch
            .set_string("function_name",
                        !loc.partition.empty() && !loc.declared ? partition_scan : "kdb")
            .set_string_list("schema_path", {"main"})
            .set_binary("arguments", scan_arguments({config.root.string(), name}))
            .set_bool("writable", !config.read_only && fs::is_directory(loc.parts.back().path));
        return response({wire::encode_ipc(branch.fill_defaults().finish())});
    }

    Result catalog_table_create(Request r, Context) override {
        auto p = wire::get_ipc(r.batch(), "request");
        require(p && wire::get_schema_path(p) == vgi::SchemaPath{"main"}, "expected schema main");
        for (auto field : {"comment", "tags", "options", "layout"})
            require(!p->GetColumnByName(field) || p->GetColumnByName(field)->IsNull(0),
                    std::string("unsupported kdb CREATE option: ") + field);
        require(!options_.aliases.contains(wire::get_string(p, "name")), "reserved kdb table alias");
        auto schema = table_schema(p);
        for (const auto& field : schema->fields()) {
            auto md = field->metadata();
            require(!md || !md->size() || (md->size() == 1 && md->Contains("vgi.column.default.v1")),
                    "unsupported kdb column metadata on " + field->name());
        }
        auto conflict = wire::get_optional_enum(p, "on_conflict").value_or("");
        auto config = catalog_options(p);
        require(!config.read_only, "bundled kdb samples are read-only");
        bool created = database(p, config).create(
            wire::get_string(p, "name"), schema, conflict == "IGNORE" || conflict == "ignore", options_);
        return reply(wire::ResultBuilder(vgi::payload_schema_of("catalog_table_create"))
                         .set_bool("created", created)
                         .finish());
    }
    void catalog_transaction_commit(Request r, Context c) override {
        database(r).finish(true);
        Dispatcher::catalog_transaction_commit(r, c);
    }
    void catalog_transaction_rollback(Request r, Context c) override {
        database(r).finish(false);
        // The SDK rollback handler calls commit virtually. Clear its scratch
        // storage directly, without re-entering our publication handler.
        Dispatcher::catalog_transaction_commit(r, c);
    }
};
} // namespace

void serve_database(const fs::path& root, const WriteOptions& options) {
    check(arrow::compute::Initialize());
    Service service(root, options);
    vgi_rpc::ServerBuilder builder;
    builder.protocol(std::string(gen::VGI_PROTOCOL_NAME))
        .protocol_version(std::string(gen::VGI_PROTOCOL_VERSION));
    service.install(builder);
    builder.build()->run();
}
} // namespace kdb
