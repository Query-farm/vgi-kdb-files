#include "objects.h"

namespace kdb {
namespace {
struct Parser {
    Bytes remaining;
    Bytes take(size_t n) {
        if (n > remaining.size())
            throw std::runtime_error("truncated serialized kdb object");
        Bytes result = remaining.substr(0, n);
        remaining.remove_prefix(n);
        return result;
    }

    Bytes name() {
        auto len = remaining.find('\0');
        require(len != Bytes::npos, "unterminated kdb symbol");
        return take(len + 1).substr(0, len);
    }

    Object parse(unsigned depth) {
        require(depth <= 24, "serialized kdb object too deeply nested");
        Object obj;
        int code = load<int8_t>(take(1));
        if (code < 0) {
            obj.atom = true;
            obj.type = -code;
            obj.count = 1;
        } else if (code == Dict || code == 127) {
            obj.type = Dict;
            obj.children.push_back(parse(depth + 1));
            obj.children.push_back(parse(depth + 1));
            return obj;
        } else {
            obj.type = code;
            if (code >= Enum && code < AnyMap) {
                obj.type = Enum;
                obj.domain = name();
                check_name(obj.domain);
            }
            take(1); // attribute
            if (code == Table) {
                obj.children.push_back(parse(depth + 1));
                return obj;
            }
            obj.count = load<uint32_t>(take(4));
            require(obj.count <= INT32_MAX && obj.count <= remaining.size(),
                    "invalid serialized kdb vector length");
        }
        if (obj.type == List) {
            for (size_t i = 0; i < obj.count; ++i)
                obj.children.push_back(parse(depth + 1));
        } else if (obj.type == Symbol) {
            for (size_t i = 0; i < obj.count; ++i)
                obj.names.push_back(name());
        } else {
            size_t stride = obj.type == Enum ? 4 : width(obj.type);
            obj.data = take(stride * obj.count);
        }
        return obj;
    }
};

} // namespace
void append_cell(const Object& value, arrow::ArrayBuilder& out, const fs::path& root, Domains& domains) {
    if (!value.count && value.type == List && out.type()->id() == arrow::Type::STRING) {
        check(dynamic_cast<arrow::StringBuilder&>(out).Append(""));
        return;
    }
    if (value.atom) {
        require(scalar_type(value.type)->Equals(out.type()), "heterogeneous kdb atoms");
        value.append(out, 0, 1, root, domains);
    } else if (value.type == Char) {
        require(out.type()->id() == arrow::Type::STRING, "heterogeneous kdb strings");
        check(dynamic_cast<arrow::StringBuilder&>(out).Append(value.data));
    } else {
        auto* list = dynamic_cast<arrow::ListBuilder*>(&out);
        require(list != nullptr, "heterogeneous kdb list");
        check(list->Append());
        value.append(*list->value_builder(), 0, value.count, root, domains);
    }
}

std::vector<std::string>& domain_names(Domains& domains, const fs::path& path) {
    auto [it, added] = domains.try_emplace(path);
    if (added)
        it->second = symbols(path);
    return it->second;
}

Object parse_serialized(const Buffer& buffer) {
    Parser p{bytes(buffer)};
    require(p.take(2) == "\xff\x01", "invalid serialized kdb header");
    Object result = p.parse(0);
    while (!p.remaining.empty()) {
        // Standalone lists can grow without their length field changing.
        if (result.type == List)
            result.children.push_back(p.parse(1));
        else if (result.type == Symbol && !result.atom)
            result.names.push_back(p.name());
        else if (!result.atom && result.type != Table && result.type != Dict) {
            auto stride = result.type == Enum ? 4 : width(result.type);
            require(p.remaining.size() % stride == 0, "partial serialized kdb vector value");
            result.count += p.remaining.size() / stride;
            result.data = Bytes(result.data.data(), result.count * stride);
            break;
        } else
            throw std::runtime_error("trailing bytes after serialized kdb object");
        ++result.count;
    }
    result.owner = buffer;
    return result;
}

Object arena_object(File& arena, uint64_t slot, size_t& budget, unsigned depth, uint64_t* data_budget) {
    require(depth <= 16 && slot >> 56 <= 1, "invalid or recursive kdb arena reference");
    uint64_t pos = 4096 + (slot & 0x00ffffffffffffffULL);
    require(pos < arena.size(), "kdb arena offset out of bounds");
    auto head = arena.read(pos, std::min<uint64_t>(16, arena.size() - pos));
    Bytes h = bytes(head);
    Object obj;
    auto tag = load<uint8_t>(h);
    if (tag == 0xfb) {
        require(load<uint8_t>(h, 1) == 0, "unsupported kdb arena object");
        obj.type = load<uint8_t>(h, 2);
        if (obj.type == AnyMap)
            obj.type = List;
        obj.count = load<uint64_t>(h, 8);
        pos += 16;
    } else if (tag >= 128) {
        obj.type = tag - 127;
        obj.count = load<uint8_t>(h, 1);
        pos += 2;
    } else {
        obj.atom = true;
        obj.type = 127 - tag;
        require(obj.type != List, "invalid arena atom");
        obj.count = 1;
        ++pos;
    }
    auto stride = obj.type == List ? 8 : obj.type == Symbol ? 4 : width(obj.type);
    require(budget >= sizeof(Object) && obj.count <= (budget - sizeof(Object)) / stride,
            "kdb list expansion exceeds batch budget");
    budget -= sizeof(Object) + obj.count * stride;
    if (data_budget) {
        require(obj.count * stride <= *data_budget, "kdb list exceeds max_repeated_objects_size");
        *data_budget -= obj.count * stride;
    }
    obj.owner = arena.read(pos, obj.count * stride);
    obj.data = bytes(obj.owner);
    if (obj.type == List) {
        for (size_t i = 0; i < obj.count; ++i)
            obj.children.push_back(
                arena_object(arena, load<uint64_t>(obj.data, i * 8), budget, depth + 1, data_budget));
    } else if (obj.type == Symbol) {
        obj.type = Enum; // indices into the ## sidecar
    } else {
        require(obj.type < Enum, "unsupported arena type");
    }
    return obj;
}

Type Object::row_type() const {
    if (atom || type == Char)
        return scalar_type(type);
    if (type == Table || type == Dict)
        throw std::runtime_error("tables or dictionaries in kdb list cells are unsupported");
    auto inner = column_type();
    return inner ? arrow::list(inner) : nullptr;
}

Type Object::column_type() const {
    if (type != List)
        return scalar_type(type);
    for (const auto& child : children)
        if (auto t = child.row_type())
            return t;
    return nullptr;
}

void Object::append(arrow::ArrayBuilder& out, size_t first, size_t n, const fs::path& root,
                    Domains& domains) const {
    if (type == List) {
        for (size_t i = first; i < first + n; ++i)
            append_cell(children.at(i), out, root, domains);
        return;
    }
    require(scalar_type(type)->Equals(out.type()), "heterogeneous kdb list elements");
    if (type == Symbol) {
        for (size_t i = first; i < first + n; ++i)
            append_symbol(out, names.at(i));
    } else if (type == Enum) {
        auto path = domain.empty() ? root : root / domain;
        append_enum(out, data.substr(first * 4, n * 4), 4, domain_names(domains, path), path);
    } else {
        size_t stride = width(type);
        append_values(out, type, data.substr(first * stride, n * stride));
    }
}
} // namespace kdb
