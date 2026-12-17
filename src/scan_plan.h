#pragma once
#include "kdb.h"
#include <vgi/table_function.h>

namespace kdb {
inline constexpr auto partition_scan = "kdb_partition_scan";

vgi::PlanResult plan_parts(const Location& loc, const vgi::PlanParams& params, bool limited);
void assign_parts(Location& loc, const std::vector<std::string>& tokens, bool limited);
} // namespace kdb
