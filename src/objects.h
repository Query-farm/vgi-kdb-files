#pragma once
#include "values.h"

namespace kdb {
// Serialized files and mapped (#) list cells share one representation.
// Payload views point into the enclosing buffer or a retained arena slice.
struct Object {
    unsigned type = List;
    bool atom = false;
    uint64_t count = 0;
    Bytes data;
    std::string domain;
    std::vector<Bytes> names;
    std::vector<Object> children;
    Buffer owner;
    Type row_type() const;
    Type column_type() const;
    void append(arrow::ArrayBuilder& out, size_t first, size_t n, const fs::path& root,
                Domains& domains) const;
};

void append_cell(const Object& value, arrow::ArrayBuilder& out, const fs::path& root, Domains& domains);
Object parse_serialized(const Buffer& buffer);
Object arena_object(File& arena, uint64_t slot, size_t& budget, unsigned depth = 0,
                    uint64_t* data_budget = nullptr);
std::vector<std::string>& domain_names(Domains& domains, const fs::path& path);
} // namespace kdb
