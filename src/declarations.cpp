#include "values.h"
#include <algorithm>
#include <sstream>

namespace kdb {
namespace {
Type declared_type(std::string name) {
    std::transform(name.begin(), name.end(), name.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    size_t depth = 0;
    while (name.ends_with("[]")) {
        name.resize(name.size() - 2);
        require(++depth <= 17, "too many declared array levels");
    }
    static const std::map<std::string, Type> types{
        {"boolean", arrow::boolean()},
        {"bool", arrow::boolean()},
        {"tinyint", arrow::int8()},
        {"smallint", arrow::int16()},
        {"int", arrow::int32()},
        {"integer", arrow::int32()},
        {"bigint", arrow::int64()},
        {"utinyint", arrow::uint8()},
        {"usmallint", arrow::uint16()},
        {"uinteger", arrow::uint32()},
        {"ubigint", arrow::uint64()},
        {"float", arrow::float32()},
        {"real", arrow::float32()},
        {"double", arrow::float64()},
        {"varchar", arrow::utf8()},
        {"string", arrow::utf8()},
        {"date", arrow::date32()},
        {"time", arrow::time64(arrow::TimeUnit::MICRO)},
        {"timestamp_ms", arrow::timestamp(arrow::TimeUnit::MILLI)},
        {"timestamp", arrow::timestamp(arrow::TimeUnit::MICRO)},
        {"timestamp_ns", arrow::timestamp(arrow::TimeUnit::NANO)}};
    require(types.contains(name), "unknown declared column type: " + name);
    Type type = types.at(name);
    while (depth > 0) {
        type = arrow::list(type);
        --depth;
    }
    return type;
}

std::string trim(std::string value) {
    auto first = value.find_first_not_of(" \t");
    require(first != std::string::npos, "empty column declaration");
    return value.substr(first, value.find_last_not_of(" \t") - first + 1);
}
} // namespace

Schema declare_columns(const std::string& spec) {
    arrow::FieldVector fields;
    std::set<std::string> seen;
    std::istringstream input(spec);
    for (std::string part; std::getline(input, part, ',');) {
        part = trim(part);
        auto sep = part.find_first_of(": \t");
        auto name = part.substr(0, sep);
        check_name(name);
        require(seen.insert(name).second, "duplicate column: " + name);
        auto type = sep == std::string::npos ? arrow::null() : declared_type(trim(part.substr(sep + 1)));
        fields.push_back(arrow::field(name, type));
    }
    require(!fields.empty() && spec.back() != ',', "empty column declaration");
    return arrow::schema(std::move(fields));
}

void native_columns(WriteOptions& opts, const std::string& spec) {
    static const std::map<std::string, unsigned> types{
        {"char", Char},           {"guid", Guid},     {"month", Month},   {"timespan", Timespan},
        {"datetime", DateTime},   {"minute", Minute}, {"second", Second}, {"time", Time},
        {"timestamp", Timestamp}, {"date", Date}};
    std::istringstream input(spec);
    for (std::string part; std::getline(input, part, ',');) {
        auto sep = part.find(':');
        require(sep != std::string::npos, "expected column:qtype in native_types");
        auto name = trim(part.substr(0, sep));
        auto type = trim(part.substr(sep + 1));
        check_name(name);
        require(types.contains(type), "unknown native q type: " + type);
        require(opts.native.emplace(name, types.at(type)).second, "duplicate native column: " + name);
    }
}
} // namespace kdb
