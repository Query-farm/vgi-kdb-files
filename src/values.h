#pragma once
#include "kdb.h"

namespace kdb {
enum Code : uint8_t {
    List = 0,
    Bool = 1,
    Guid = 2,
    Byte = 4,
    Short = 5,
    Int = 6,
    Long = 7,
    Real = 8,
    Float = 9,
    Char = 10,
    Symbol = 11,
    Timestamp = 12,
    Month = 13,
    Date = 14,
    DateTime = 15,
    Timespan = 16,
    Minute = 17,
    Second = 18,
    Time = 19,
    Enum = 20,
    AnyMap = 77,
    Table = 98,
    Dict = 99
};
struct ColumnLayout {
    fs::path domain;
    Type type;
    uint64_t rows = 0;
    unsigned code = 0, attr = 0, leaf = 0;
    size_t start = 0, stride = 0;
    bool typed_list = false, untyped = false;
};
int compare_values(const arrow::Array& left, int64_t i, const arrow::Array& right, int64_t j);
ColumnLayout inspect_column(const fs::path& path);
size_t width(unsigned code);
Type scalar_type(unsigned code);
void append_values(arrow::ArrayBuilder& builder, unsigned code, Bytes values);
void append_symbol(arrow::ArrayBuilder& builder, Bytes text);
void append_enum(arrow::ArrayBuilder& builder, Bytes values, size_t stride,
                 std::vector<std::string>& names, const fs::path& path);
} // namespace kdb
