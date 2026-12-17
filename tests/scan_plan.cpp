#include "scan_plan.h"
#include "wire.h"
#include <catch2/catch_test_macros.hpp>

using namespace kdb;
namespace wire = vgi::wire;

namespace {
Location sample() {
    return {
        "db",
        "year",
        {{"east/2021/t", 2021}, {"west/2021/t", 2021}, {"east/2023/t", 2023}, {"east/2025/t", 2025}}};
}
} // namespace

TEST_CASE("plan pages agree on exact keys and ranges across segments") {
    auto loc = sample();
    vgi::PlanParams params;
    params.max_splits_per_response = 2;
    auto a = plan_parts(loc, params, false);
    REQUIRE(a.splits.size() == 2);
    REQUIRE(a.max_workers == 4);
    REQUIRE(a.estimated_total_splits == 4);
    REQUIRE(a.next_cursor);
    params.cursor = a.next_cursor;
    auto b = plan_parts(loc, params, false);
    REQUIRE(b.splits.size() == 2);
    REQUIRE(b.max_workers == a.max_workers);
    REQUIRE_FALSE(b.next_cursor);
    REQUIRE(a.key_grouping);
    REQUIRE(a.key_grouping == b.key_grouping);
    REQUIRE(a.range_partitioning);
    REQUIRE(a.range_partitioning == b.range_partitioning);
    auto keys = wire::get_binary_list(wire::decode_ipc(*a.key_grouping), "keys");
    REQUIRE(keys.size() == 1);
    auto transform = wire::decode_ipc(keys.front());
    REQUIRE(wire::get_string(transform, "id") == "vgi.identity/1");
    auto path = wire::get_binary_list(transform, "inputs");
    REQUIRE(path.size() == 1);
    REQUIRE(wire::get_string_list(wire::decode_ipc(path.front()), "components") ==
            std::vector<std::string>{"year"});
    auto ranges = wire::decode_ipc(*a.range_partitioning);
    auto range = wire::decode_ipc(wire::get_binary_list(ranges, "keys").at(0));
    REQUIRE(wire::get_enum(range, "direction") == "ASC");
    REQUIRE(wire::get_enum(range, "null_order") == "NULLS_LAST");
    auto points = wire::get_ipc(ranges, "split_points");
    REQUIRE(points->num_rows() == 2);
    REQUIRE(points->column(0)->type_id() == arrow::Type::INT32);
    auto& years = dynamic_cast<const arrow::Int32Array&>(*points->column(0));
    REQUIRE(years.Value(0) == 2023);
    REQUIRE(years.Value(1) == 2025);
    std::vector<int64_t> indices{0, 0, 1, 2};
    for (size_t i = 0; i < indices.size(); ++i) {
        auto& split = (i < 2 ? a : b).splits[i % 2];
        REQUIRE(split.range_index == indices[i]);
        REQUIRE_FALSE(split.rows_exact);
        REQUIRE(split.key_value);
        auto key = wire::decode_ipc(*split.key_value);
        REQUIRE(key->num_rows() == 1);
        REQUIRE(dynamic_cast<const arrow::Int32Array&>(*key->column(0)).Value(0) == loc.parts[i].value);
        auto assigned = loc;
        assign_parts(assigned, {split.payload}, false);
        REQUIRE(assigned.parts.size() == 1);
        REQUIRE(assigned.parts[0].path == loc.parts[i].path);
    }
}

TEST_CASE("split tokens reject replaced segments, new versions and malformed indices") {
    auto loc = sample();
    vgi::PlanParams params;
    params.max_splits_per_response = 1;
    auto plan = plan_parts(loc, params, false);
    auto token = plan.splits.front().payload;
    REQUIRE_THROWS(assign_parts(loc, {token + "junk"}, false));
    REQUIRE_THROWS(assign_parts(loc, {token + "9"}, false));
    auto changed = loc;
    changed.parts[1].path = "north/2021/t";
    REQUIRE_THROWS(assign_parts(changed, {token}, false));
    params.cursor = plan.next_cursor;
    REQUIRE_THROWS(plan_parts(changed, params, false));
    ++loc.catalog_version;
    REQUIRE_THROWS(assign_parts(loc, {token}, false));
}

TEST_CASE("a shared read budget cannot be split or claim a single key") {
    auto loc = sample();
    auto plan = plan_parts(loc, {}, true);
    REQUIRE(plan.splits.size() == 1);
    REQUIRE(plan.max_workers == 1);
    REQUIRE_FALSE(plan.key_grouping);
    REQUIRE_FALSE(plan.range_partitioning);
    auto token = plan.splits.front().payload;
    REQUIRE_THROWS(assign_parts(loc, {token, token}, true));
    assign_parts(loc, {token}, true);
    REQUIRE(loc.parts.size() == 4);
}
