#pragma once

#include "kdb.h"
#include <chrono>
#include <vgi/pushdown.h>
#include <vgi/statistics.h>

namespace kdb {
inline std::optional<vgi::StatValue> statistic(const arrow::Scalar& scalar) {
    using S = vgi::StatValue;
    if (!scalar.is_valid)
        return std::nullopt;
    // VGI transports temporal bounds as text. Restrict dates to years that
    // round-trip through Arrow formatting and DuckDB's default date parser.
    using namespace std::chrono;
    constexpr auto first = sys_days(year(1) / January / 1).time_since_epoch();
    constexpr auto end = sys_days(year(10000) / January / 1).time_since_epoch();
    switch (scalar.type->id()) {
        case arrow::Type::INT16:
            return S::integer(static_cast<const arrow::Int16Scalar&>(scalar).value);
        case arrow::Type::INT32:
            return S::integer(static_cast<const arrow::Int32Scalar&>(scalar).value);
        case arrow::Type::INT64:
            return S::integer(static_cast<const arrow::Int64Scalar&>(scalar).value);
        case arrow::Type::UINT8:
            return S::integer(static_cast<const arrow::UInt8Scalar&>(scalar).value);
        case arrow::Type::FLOAT:
            return S::floating(static_cast<const arrow::FloatScalar&>(scalar).value);
        case arrow::Type::DOUBLE:
            return S::floating(static_cast<const arrow::DoubleScalar&>(scalar).value);
        case arrow::Type::STRING:
        case arrow::Type::BOOL:
        case arrow::Type::TIME64:
            return S::text(scalar.ToString());
        case arrow::Type::TIMESTAMP: {
            auto unit = static_cast<const arrow::TimestampType&>(*scalar.type).unit();
            if (unit == arrow::TimeUnit::MILLI) {
                auto value = milliseconds(static_cast<const arrow::TimestampScalar&>(scalar).value);
                if (value < first || value >= end)
                    return std::nullopt;
            }
            return S::text(scalar.ToString());
        }
        case arrow::Type::DATE32: {
            auto value = days(static_cast<const arrow::Date32Scalar&>(scalar).value);
            if (value < first || value >= end)
                return std::nullopt;
            return S::text(scalar.ToString());
        }
        default:
            return std::nullopt;
    }
}
inline std::function<bool(int64_t)> partition_filter(const Location& loc,
                                                     const vgi::PushdownFilters& filters) {
    if (loc.partition.empty() || filters.empty() || loc.declared)
        return {};
    return [key = loc.partition, filters](int64_t v) {
        vgi::ColumnStatistics stats;
        stats.column_name = key;
        stats.has_null = false;
        stats.min = stats.max = (key == "date" || key == "month")
                                    ? statistic(arrow::Date32Scalar(int32_t(v)))
                                    : vgi::StatValue::integer(v);
        return filters.may_match({stats});
    };
}

} // namespace kdb
