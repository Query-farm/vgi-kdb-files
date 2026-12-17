#include "scan_plan.h"
#include "scan_stats.h"
#include "wire.h"
#include <algorithm>
#include <charconv>
#include <vgi/generated/vgi_protocol_schemas.hpp>
#include <vgi_rpc/crypto.h>

namespace kdb {
namespace {
// Split references are indices into the resolved view. Check its identity on
// every redemption, including when one segment was swapped for another and
// the number of entries stayed the same. Never accept a path from a token.
std::string view_id(const Location& loc) {
    vgi_rpc::crypto::Sha256 digest;
    digest.update(loc.partition);
    digest.update_byte(0);
    digest.update(std::to_string(loc.catalog_version));
    for (const auto& part : loc.parts) {
        digest.update_byte(0);
        digest.update(std::to_string(part.value));
        digest.update_byte(0);
        digest.update(part.path.string());
    }
    return digest.hex_digest() + ":";
}

size_t split_index(const std::string& token, const std::string& view, size_t count) {
    require(token.starts_with(view), "kdb partition list changed after scan planning");
    size_t index;
    auto end = token.data() + token.size();
    auto [last, ec] = std::from_chars(token.data() + view.size(), end, index);
    require(ec == std::errc{} && last == end && index < count, "invalid kdb split index");
    return index;
}

// The catalog orders parts by virtual key, then segment path. A boundary
// belongs to the range on its right. All segments for one key share a range.
std::vector<int64_t> distribution(const Location& loc, const std::vector<size_t>& selected,
                                  vgi::PlanResult& plan) {
    namespace gen = vgi::generated;
    namespace wire = vgi::wire;
    auto path = wire::encode_ipc(wire::ResultBuilder(gen::FieldPathSchema())
                                     .set_string_list("components", {loc.partition})
                                     .finish());
    auto transform = wire::encode_ipc(wire::ResultBuilder(gen::TransformSpecSchema())
                                          .set_string("id", "vgi.identity/1")
                                          .set_binary_list("inputs", {path})
                                          .set_null("parameters")
                                          .finish());
    plan.key_grouping = wire::encode_ipc(
        wire::ResultBuilder(gen::KeyGroupingSchema()).set_binary_list("keys", {transform}).finish());
    auto prev = loc.parts[selected.front()].value;
    auto type = loc.key(prev)->type;
    auto points = get(arrow::MakeBuilder(type));
    std::vector<int64_t> indices;
    indices.reserve(selected.size());
    for (auto index : selected) {
        auto key = loc.parts[index].value;
        require(key >= prev, "kdb partitions are out of order");
        if (key != prev) {
            check(points->AppendScalar(*loc.key(key)));
            prev = key;
        }
        indices.push_back(points->length());
    }
    auto array = get(points->Finish());
    auto schema = arrow::schema({arrow::field(loc.partition, type)});
    auto batch = arrow::RecordBatch::Make(schema, array->length(), {array});
    auto range = wire::encode_ipc(wire::ResultBuilder(gen::RangeKeySchema())
                                      .set_binary("transform", transform)
                                      .set_enum("direction", "ASC")
                                      .set_enum("null_order", "NULLS_LAST")
                                      .finish());
    plan.range_partitioning = wire::encode_ipc(wire::ResultBuilder(gen::RangePartitioningSchema())
                                                   .set_binary_list("keys", {range})
                                                   .set_binary("split_points", wire::encode_ipc(batch))
                                                   .finish());
    return indices;
}
} // namespace

vgi::PlanResult plan_parts(const Location& loc, const vgi::PlanParams& params, bool limited) {
    vgi::PlanResult result;
    auto view = view_id(loc);
    // Row and byte limits are scan-wide. One reader owns the whole budget.
    if (limited) {
        result.max_workers = result.estimated_total_splits = 1;
        result.splits.emplace_back().payload = view + "all";
        return result;
    }
    if (!loc.partition.empty() && !loc.parts.empty() &&
        loc.parts.front().path.parent_path().filename() == schema_directory(loc.partition)) {
        result.max_workers = 1;
        result.estimated_total_splits = 0;
        return result;
    }
    auto keep = partition_filter(loc, params.pushdown_filters);
    std::vector<size_t> selected;
    for (size_t i = 0; i < loc.parts.size(); ++i)
        if (!keep || keep(loc.parts[i].value))
            selected.push_back(i);
    result.estimated_total_splits = selected.size();
    // DuckDB's VGI adapter defaults to one reader without a positive max_workers.
    // Advertise all independent splits across pages. DuckDB schedules the readers.
    result.max_workers = std::max<size_t>(1, selected.size());
    if (selected.empty())
        return result;
    // A partition value may occur in multiple segments. Each split still
    // emits exactly one key, and the engine claims the splits independently.
    std::vector<int64_t> indices;
    if (!loc.partition.empty() && !loc.declared)
        indices = distribution(loc, selected, result);
    size_t start = params.cursor ? split_index(*params.cursor, view, selected.size()) : 0;
    size_t count = std::min<size_t>(selected.size() - start, 512);
    if (params.max_splits_per_response && *params.max_splits_per_response > 0)
        count = std::min<size_t>(count, *params.max_splits_per_response);
    if (start + count < selected.size())
        result.next_cursor = view + std::to_string(start + count);
    for (size_t offset = start; offset < start + count; ++offset) {
        auto i = selected[offset];
        const auto& part = loc.parts[i];
        auto& split = result.splits.emplace_back();
        split.payload = view + std::to_string(i);
        if (result.key_grouping) {
            split.range_index = indices[offset];
            auto key = loc.key(part.value);
            auto schema = arrow::schema({arrow::field(loc.partition, key->type)});
            split.key_value = vgi::wire::encode_ipc(
                arrow::RecordBatch::Make(schema, 1, {get(arrow::MakeArrayFromScalar(*key, 1))}));
        }
        try {
            split.estimated_rows = estimate_part_rows(part, loc.partition);
        } catch (const std::runtime_error&) {
            // Missing estimates are fine. The reader validates selected files.
        }
    }
    return result;
}

void assign_parts(Location& loc, const std::vector<std::string>& tokens, bool limited) {
    auto view = view_id(loc);
    if (limited) {
        require(tokens.size() == 1 && tokens[0] == view + "all", "invalid limited kdb scan");
        return;
    }
    std::vector<Part> assigned;
    for (const auto& token : tokens)
        assigned.push_back(loc.parts[split_index(token, view, loc.parts.size())]);
    loc.parts = std::move(assigned);
}

} // namespace kdb
