#include "objects.h"
#include <algorithm>
#include <arrow/compute/api_vector.h>
#include <arrow/compute/cast.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/api.h>
#include <arrow/util/byte_size.h>
#include <set>

namespace kdb {
namespace {
constexpr size_t batch_rows = 8192;
constexpr size_t list_budget = 128 * 1024 * 1024;

// A mapped column containing only untyped empty lists carries no leaf
// information. The hidden Arrow schema also retains SQL default metadata.
Schema hints_for(const fs::path& path) {
    auto file = path / schema_hints;
    if (!fs::exists(file))
        return {};
    File in(file);
    require(in.size() <= 16 * 1024 * 1024, "oversized kdb schema hints");
    arrow::io::BufferReader stream(in.whole());
    arrow::ipc::DictionaryMemo memo;
    return get(arrow::ipc::ReadSchema(&stream, &memo));
}

unsigned leaf_code(const Object& obj) {
    if (obj.type != List)
        return obj.type;
    for (auto& child : obj.children)
        if (auto leaf = leaf_code(child))
            return leaf;
    return 0;
}

// A serialized column needs a full decode. For native vectors the primary
// file alone gives the row count, even for lists with a separate arena.
std::optional<ColumnLayout> read_layout(File& file) {
    ColumnLayout layout;
    auto head = file.read(0, std::min<uint64_t>(file.size(), 4096));
    Bytes h = bytes(head);
    if (h.starts_with("\xff\x01")) {
        return std::nullopt;
    }
    if (h.starts_with("\xfe\x20")) {
        layout.code = load<uint8_t>(h, 2);
        layout.start = 16;
        layout.attr = load<uint8_t>(h, 3);
        if (layout.code > AnyMap && layout.code <= AnyMap + Time) {
            layout.typed_list = true;
            layout.code -= AnyMap;
            layout.stride = 8;
            layout.type = layout.code == Char ? arrow::utf8() : arrow::list(scalar_type(layout.code));
        } else {
            layout.stride = width(layout.code);
            layout.type = scalar_type(layout.code);
        }
    } else if (h.starts_with("\xfd\x20")) {
        require(h.size() == 4096 && load<uint8_t>(h, 4080) == 0xfd, "invalid kdb page");
        layout.start = 4096;
        layout.stride = 8;
        layout.attr = load<uint8_t>(h, 4083);
        auto flag = load<uint8_t>(h, 4081);
        layout.code = load<uint8_t>(h, 4082);
        if (!(flag == 1 && layout.code == AnyMap)) {
            require(flag == 0 && layout.code >= Enum && layout.code < AnyMap,
                    "unsupported kdb page type");
            Bytes name = h.substr(16, 256);
            layout.domain = name.substr(0, name.find('\0'));
            check_name(layout.domain.string());
            layout.code = Enum;
            layout.type = arrow::utf8();
        }
    } else if (h.starts_with("\xfe")) {
        auto end = h.find('\0', 1);
        require(end >= 2 && end <= 10, "invalid legacy enum header");
        layout.domain = h.substr(1, end - 1);
        check_name(layout.domain.string());
        layout.code = Enum;
        layout.type = arrow::utf8();
        layout.start = 24;
        layout.stride = 4;
        layout.attr = load<uint8_t>(h, 11);
    } else
        throw std::runtime_error("unrecognized kdb header");

    require(file.size() >= layout.start && layout.attr <= 4, "truncated or invalid kdb header");
    auto size = file.size() - layout.start;
    if (layout.attr <= 1) {
        // q 4.1+ often leaves a zero count. Plain and sorted data run to EOF.
        require(size % layout.stride == 0, "file ends in the middle of a row");
        layout.rows = size / layout.stride;
    } else {
        layout.rows = load<uint64_t>(h, layout.start - 8);
        require(layout.rows <= size / layout.stride, "indexed row count exceeds file size");
        if (layout.attr == 3 || layout.attr == 4) {
            auto trailer = size - layout.rows * layout.stride;
            auto after = layout.attr == 3 ? 0 : layout.rows * 8;
            require(trailer >= after + (layout.attr == 3 ? 8 : 16) &&
                        load<uint64_t>(bytes(file.read(file.size() - after - 8, 8))) == layout.rows,
                    "inconsistent kdb index count");
        }
    }
    return layout;
}

struct Column : ColumnLayout {
    fs::path path;
    std::optional<File> file, side;
    std::optional<Object> serialized;

    explicit Column(Object obj) {
        require(!obj.atom, "expected kdb column vector");
        type = obj.column_type();
        if (!type) {
            untyped = true;
            type = arrow::utf8();
        }
        rows = obj.count;
        serialized = std::move(obj);
    }

    explicit Column(fs::path source) : path(std::move(source)), file(std::in_place, path) {
        auto layout = read_layout(*file);
        if (!layout) {
            *this = Column(parse_serialized(file->whole()));
            return;
        }
        static_cast<ColumnLayout&>(*this) = std::move(*layout);
        if (typed_list) {
            side.emplace(path.string() + "#");
            require(side->size() % width(code) == 0, "partial list element");
        }
        if (code == AnyMap) {
            side.emplace(path.string() + "#");
            require(side->size() >= 4096 && bytes(side->read(0, 2)) == "\xfd\x20", "invalid kdb arena");
            for (size_t first = 0; first < rows && !type; first += batch_rows) {
                auto refs =
                    file->read(start + first * 8, std::min<uint64_t>(batch_rows, rows - first) * 8);
                for (int64_t i = 0; i < refs->size() && !type; i += 8) {
                    auto slot = load<uint64_t>(bytes(refs), i);
                    size_t budget = list_budget;
                    auto obj = arena_object(*side, slot, budget);
                    type = obj.row_type();
                    if (type)
                        leaf = leaf_code(obj);
                }
            }
            if (!type) {
                auto schema = hints_for(path.parent_path());
                auto field = schema ? schema->GetFieldByName(path.filename().string()) : nullptr;
                untyped = !field;
                type = field && field->type()->id() == arrow::Type::LIST ? field->type() : arrow::utf8();
            }
        }
    }

    std::shared_ptr<arrow::Array> read(size_t start_row, size_t count, const Location& loc,
                                       Domains& domains, const arrow::Int32Array* indices = nullptr,
                                       uint64_t extra = 1ULL << 30) {
        const auto& root =
            !domain.empty() && !loc.domain_overlay.empty() && fs::exists(loc.domain_overlay / domain)
                ? loc.domain_overlay
                : loc.root;
        auto out = get(arrow::MakeBuilder(type));
        check(out->Reserve(indices ? indices->length() : count));
        size_t budget = list_budget;
        uint64_t data_budget =
            side && extra && extra <= UINT64_MAX - side->size() ? side->size() + extra : UINT64_MAX;
        auto append = [&](size_t first, size_t n) {
            if (serialized) {
                serialized->append(*out, first, n, root, domains);
            } else {
                auto buffer = file->read(start + first * stride, n * stride);
                auto data = bytes(buffer);
                if (code == Enum) {
                    append_enum(*out, data, stride, domain_names(domains, root / domain), root / domain);
                } else if (code == AnyMap) {
                    auto names = path.string() + "##";
                    for (size_t i = 0; i < n; ++i) {
                        auto value =
                            arena_object(*side, load<uint64_t>(data, i * 8), budget, 0, &data_budget);
                        append_cell(value, *out, names, domains);
                    }
                } else if (side) {
                    auto w = width(code);
                    auto pos = first ? load<uint64_t>(bytes(file->read(start + first * 8 - 8, 8))) : 0;
                    for (size_t i = 0; i < n; ++i) {
                        auto end = load<uint64_t>(data, i * 8);
                        require(end >= pos && end <= side->size() / w && end - pos <= budget / w,
                                "invalid kdb list end or list exceeds batch budget");
                        budget -= (end - pos) * w;
                        auto values = side->read(pos * w, (end - pos) * w);
                        if (code == Char) {
                            check(dynamic_cast<arrow::StringBuilder&>(*out).Append(bytes(values)));
                        } else {
                            auto& list = dynamic_cast<arrow::ListBuilder&>(*out);
                            check(list.Append());
                            append_values(*list.value_builder(), code, bytes(values));
                        }
                        pos = end;
                    }
                } else
                    append_values(*out, code, data);
            }
        };
        if (!indices)
            append(start_row, count);
        else {
            for (int64_t i = 0; i < indices->length();) {
                auto first = indices->Value(i);
                auto end = first + 1;
                ++i;
                while (i < indices->length() && indices->Value(i) == end) {
                    ++end;
                    ++i;
                }
                require(first >= 0 && size_t(end) <= count, "invalid prefilter selection");
                append(start_row + first, end - first);
            }
        }
        auto array = get(out->Finish());
        check(array->ValidateFull());
        return array;
    }
};

// Bind all columns of the latest part. At scan time only open projected
// columns and the leading physical column, which determines the row count.
struct Columns {
    std::map<std::string, Column> columns;
    arrow::FieldVector fields;
    uint64_t rows = 0;
    Buffer backing;
    explicit Columns(const Location& loc, const Part& part, Schema projection = {},
                     bool strict = false) {
        auto hints = fs::is_directory(part.path) ? hints_for(part.path) : nullptr;
        const auto& key = loc.partition;
        if (!key.empty()) {
            auto hint = hints ? hints->GetFieldByName(key) : nullptr;
            fields.push_back(arrow::field(key, loc.key(part.value)->type, !hint || hint->nullable(),
                                          hint ? hint->metadata() : nullptr));
        }
        std::set<std::string> names;
        auto add = [&](std::string name, auto&& source) {
            check_name(name);
            require(names.insert(name).second, "duplicate kdb column: " + name);
            if (name == key || (projection && !columns.empty() && !projection->GetFieldByName(name)))
                return;
            try {
                Column col(std::move(source));
                if (col.untyped && projection) {
                    auto specified = projection->GetFieldByName(name);
                    if (specified && specified->type()->id() == arrow::Type::LIST)
                        col.type = specified->type();
                }
                if (columns.empty())
                    rows = col.rows;
                require(col.rows >= rows && (!strict || col.rows == rows), "inconsistent column length");
                auto hint = hints ? hints->GetFieldByName(name) : nullptr;
                fields.push_back(arrow::field(name, col.type, !hint || hint->nullable(),
                                              hint ? hint->metadata() : nullptr));
                columns.emplace(name, std::move(col));
            } catch (const std::exception& e) {
                throw std::runtime_error((part.path / name).string() + ": " + e.what());
            }
        };
        if (fs::is_directory(part.path)) {
            for (const auto& name : symbols(part.path / ".d"))
                add(name, part.path / name);
        } else {
            backing = File(part.path).whole();
            Object obj = parse_serialized(backing);
            auto table = [&](Object& t) {
                require(t.type == Table && t.children.at(0).type == Dict,
                        "expected serialized kdb table");
                auto& dict = t.children[0].children;
                require(dict[0].type == Symbol && !dict[0].atom && dict[1].type == List &&
                            dict[0].names.size() == dict[1].children.size(),
                        "invalid kdb table dictionary");
                for (size_t i = 0; i < dict[0].names.size(); ++i)
                    add(std::string(dict[0].names[i]), std::move(dict[1].children[i]));
            };
            if (obj.type == Dict) {
                table(obj.children[0]);
                table(obj.children[1]);
            } else
                table(obj);
        }
        require(!columns.empty(), "no physical columns in " + part.path.string());
        if (projection) {
            for (const auto& field : projection->fields()) {
                if (field->name() == key)
                    continue;
                auto it = columns.find(field->name());
                require(
                    it != columns.end() &&
                        (field->type()->id() == arrow::Type::NA ||
                         it->second.type->Equals(field->type()) ||
                         (loc.declared && arrow::compute::CanCast(*it->second.type, *field->type()))),
                    "missing column or changed type for " + field->name() + " in " + part.path.string());
            }
        }
    }
};

// Only a native sorted vector promises that its two ends bound every value.
// A p# index groups equal values but does not order the groups. Enum IDs
// need not follow string order, and lists are stored as offsets.
std::optional<ColumnBounds> sorted_bounds(File& file, const ColumnLayout& layout) {
    if (layout.attr != 1 || !layout.rows || layout.typed_list || layout.code == AnyMap ||
        layout.code == Guid || layout.code == Char || layout.code == Enum ||
        (clickhouse_nulls() && (layout.code == Real || layout.code == Float)))
        return std::nullopt;
    auto at = [&](uint64_t i) {
        auto builder = get(arrow::MakeBuilder(layout.type));
        auto cell = file.read(layout.start + i * layout.stride, layout.stride);
        append_values(*builder, layout.code, bytes(cell));
        return get(builder->Finish());
    };
    auto last = at(layout.rows - 1);
    if (last->IsNull(0))
        return std::nullopt;
    auto first = at(0);
    bool has_null = first->IsNull(0);
    if (has_null) {
        // q orders nulls first. A single known endpoint would be taken as
        // both bounds by DuckDB, so find the first non-null or omit the range.
        uint64_t lo = 0, hi = layout.rows - 1;
        while (hi - lo > 1) {
            auto mid = lo + (hi - lo) / 2;
            if (at(mid)->IsNull(0))
                lo = mid;
            else
                hi = mid;
        }
        first = at(hi);
    }
    if (compare_values(*first, 0, *last, 0) > 0)
        return std::nullopt;
    return ColumnBounds{first, last, has_null};
}

std::optional<ColumnBounds> physical_bounds(const Location& loc, const std::string& name) {
    check_name(name);
    std::optional<ColumnBounds> result;
    // Test the schema partition first. Unsorted columns require no more opens.
    for (auto it = loc.parts.rbegin(); it != loc.parts.rend(); ++it) {
        File file(it->path / name);
        auto layout = read_layout(file);
        if (!layout)
            return std::nullopt;
        auto bounds = sorted_bounds(file, *layout);
        if (!bounds)
            return std::nullopt;
        if (!result) {
            result = std::move(bounds);
            continue;
        }
        if (!bounds->min->type()->Equals(result->min->type()))
            return std::nullopt;
        if (compare_values(*bounds->min, 0, *result->min, 0) < 0)
            result->min = bounds->min;
        if (compare_values(*bounds->max, 0, *result->max, 0) > 0)
            result->max = bounds->max;
        result->has_null |= bounds->has_null;
    }
    return result;
}
} // namespace

TableBounds column_bounds(const Location& loc, bool use_sort_order) {
    TableBounds result;
    if (loc.declared || loc.parts.empty() || !fs::is_directory(loc.parts.back().path))
        return result;
    if (!loc.partition.empty()) {
        if (loc.parts.front().path.parent_path().filename() == schema_directory(loc.partition))
            return result;
        auto [lo, hi] =
            std::minmax_element(loc.parts.begin(), loc.parts.end(),
                                [](const Part& a, const Part& b) { return a.value < b.value; });
        auto key = [&](int64_t value) { return get(arrow::MakeArrayFromScalar(*loc.key(value), 1)); };
        result.emplace(loc.partition, ColumnBounds{key(lo->value), key(hi->value), false});
    }
    if (!use_sort_order || !nullable_numbers())
        return result;
    for (const auto& name : symbols(loc.parts.back().path / ".d")) {
        if (name == loc.partition)
            continue;
        try {
            if (auto bounds = physical_bounds(loc, name))
                result.emplace(name, std::move(*bounds));
        } catch (const std::runtime_error&) {
            // An unreadable file in a partition that could be pruned is not a
            // reason to fail planning. The scan validates every selected file.
        }
    }
    return result;
}

std::optional<int64_t> estimate_part_rows(const Part& part, const std::string& partition) {
    if (!fs::is_directory(part.path))
        return std::nullopt;
    auto names = symbols(part.path / ".d");
    auto first =
        std::find_if(names.begin(), names.end(), [&](const auto& name) { return name != partition; });
    if (first == names.end())
        return std::nullopt;
    check_name(*first);
    File file(part.path / *first);
    auto layout = read_layout(file);
    if (!layout || layout->rows > uint64_t(INT64_MAX))
        return std::nullopt;
    return static_cast<int64_t>(layout->rows);
}

std::optional<int64_t> estimate_rows(const Location& loc) {
    int64_t total = 0;
    for (const auto& part : loc.parts) {
        auto rows = estimate_part_rows(part, loc.partition);
        if (!rows || *rows > INT64_MAX - total)
            return std::nullopt;
        total += *rows;
    }
    return total;
}

ColumnLayout inspect_column(const fs::path& path) {
    auto col = Column(path);
    require(!col.serialized, "cannot append to a serialized kdb column: " + path.string());
    return col;
}

Schema describe(const Location& location, bool strict) {
    auto schema =
        arrow::schema(Columns(location, location.parts.back(), location.declared, strict).fields);
    if (!location.declared)
        return schema;
    arrow::FieldVector fields;
    for (auto& wanted : location.declared->fields()) {
        auto from = schema->GetFieldByName(wanted->name());
        require(bool(from), "missing kdb column: " + wanted->name());
        fields.push_back(wanted->type()->id() == arrow::Type::NA ? from
                                                                 : from->WithType(wanted->type()));
    }
    return arrow::schema(std::move(fields));
}

struct Reader::OpenPart : Columns {
    struct Range {
        uint64_t begin, end;
    };
    std::vector<Range> ranges;
    uint64_t first = 0;
    using Columns::Columns;

    // The final vector in a p# index stores the start row of each group,
    // followed by the row count. Validate it before using it to skip rows.
    static Buffer group_starts(Column& col) {
        auto& file = *col.file;
        auto bad = "invalid kdb parted index: " + col.path.string();
        uint64_t offset =
            ((col.start + col.rows * col.stride + 7) & ~uint64_t(7)) + (col.start == 4096 ? 8 : 0);
        require(offset <= file.size() && file.size() - offset >= 40, bad);
        auto head = file.read(offset, 16);
        auto code = load<uint8_t>(bytes(head), 2);
        auto groups = load<uint64_t>(bytes(head), 8);
        require((code == col.code || (col.code == Enum && code >= Enum && code < AnyMap)) &&
                    load<uint8_t>(bytes(head), 3) == 2 && groups > 0 && groups <= col.rows,
                bad);
        auto remaining = file.size() - offset - 32;
        require(groups <= (remaining - 8) / (col.stride + 8), bad);
        auto size = (groups + 1) * 8;
        auto header = file.read(file.size() - size - 16, 16);
        require(load<uint8_t>(bytes(header), 2) == Long &&
                    load<uint64_t>(bytes(header), 8) == groups + 1,
                bad);
        auto data = file.read(file.size() - size, size);
        require(load<uint64_t>(bytes(data)) == 0 && load<uint64_t>(bytes(data), size - 8) == col.rows,
                bad);
        for (size_t i = 8; i < size; i += 8)
            require(load<uint64_t>(bytes(data), i) > load<uint64_t>(bytes(data), i - 8), bad);
        return data;
    }

    void select(const Location& loc, Domains& domains, RangeFilters filters, const SortKey& key) {
        if (!rows)
            return;
        ranges.push_back({0, rows});
        if (key.size() > 1 && !filters.contains(key.front()))
            filters[key.front()] = [](auto&, auto&) { return true; };
        for (auto& [name, keep] : filters) {
            if (!columns.contains(name) || ranges.empty())
                continue;
            auto& col = columns.at(name);
            if (loc.declared) {
                auto target = loc.declared->GetFieldByName(name);
                if (target && target->type()->id() != arrow::Type::NA &&
                    !target->type()->Equals(col.type))
                    continue;
            }
            if ((col.attr != 1 && col.attr != 3) || col.side || col.code == Guid || col.code == Char)
                continue;
            auto at = [&](uint64_t i) { return get(col.read(i, 1, loc, domains)->GetScalar(0)); };
            std::vector<Range> selected;
            auto add = [&](uint64_t begin, uint64_t end) {
                if (!selected.empty() && selected.back().end == begin)
                    selected.back().end = end;
                else
                    selected.push_back({begin, end});
            };
            // Later key columns are sorted only within an equal prefix.
            // An attribute on the leading column certifies the primary order.
            bool composite = key.size() > 1 && name == key.front();
            auto visit = [&](auto& self, uint64_t begin, uint64_t end, size_t offset) -> void {
                for (size_t i = offset; i < (composite ? key.size() : 1); ++i) {
                    const auto& component = composite ? key[i] : name;
                    auto& current = columns.at(component);
                    auto low = current.read(begin, 1, loc, domains);
                    auto high = current.read(end - 1, 1, loc, domains);
                    int cmp = compare_values(*low, 0, *high, 0);
                    require(cmp <= 0, "invalid sorted kdb column: " + component);
                    auto predicate = filters.find(component);
                    if (predicate != filters.end() &&
                        !predicate->second(*get(low->GetScalar(0)), *get(high->GetScalar(0))))
                        return;
                    if (cmp)
                        break;
                }
                if (end - begin <= batch_rows)
                    return add(begin, end);
                auto mid = begin + (end - begin) / 2;
                self(self, begin, mid, offset);
                self(self, mid, end, offset);
            };
            if (col.attr == 1) {
                for (auto [begin, end] : ranges)
                    visit(visit, begin, end, 0);
            } else {
                auto starts = group_starts(col);
                size_t current = 0;
                for (int64_t i = 8; i < starts->size() && current < ranges.size(); i += 8) {
                    auto begin = load<uint64_t>(bytes(starts), i - 8),
                         end = load<uint64_t>(bytes(starts), i);
                    if (end <= ranges[current].begin)
                        continue;
                    auto value = at(begin);
                    bool match = keep(*value, *value);
                    while (current < ranges.size() && ranges[current].begin < end) {
                        auto range = ranges[current];
                        if (match) {
                            auto lo = std::max(begin, range.begin), hi = std::min(end, range.end);
                            if (composite && hi - lo > batch_rows)
                                visit(visit, lo, hi, 1);
                            else
                                add(lo, hi);
                        }
                        if (range.end > end)
                            break;
                        ++current;
                    }
                }
            }
            ranges = std::move(selected);
        }
        std::reverse(ranges.begin(), ranges.end());
        if (!ranges.empty())
            first = ranges.back().begin;
    }
};

Reader::Reader(Location loc, Schema projection, std::function<bool(int64_t)> keep, RangeFilters filters,
               ReadOptions options)
    : location_(std::move(loc)), projection_(std::move(projection)), keep_(std::move(keep)),
      filters_(std::move(filters)), options_(std::move(options)) {
    // Replacing native nulls by zeros does not preserve q's nulls-first ordering.
    if (!nullable_numbers())
        options_.use_sort_order = false;
    require(options_.block_rows > 0 && options_.block_rows <= INT32_MAX && options_.max_rows >= 0 &&
                options_.max_bytes >= 0 && options_.repeated_bytes >= 0,
            "invalid kdb scan limits");
}
Reader::~Reader() = default;

Batch Reader::next() {
    while (index_ < location_.parts.size()) {
        auto& part = location_.parts[index_];
        if (!open_) {
            if (keep_ && !keep_(part.value)) {
                ++index_;
                continue;
            }
            auto projected = projection_->fields();
            SortKey key;
            if (options_.use_sort_order && !location_.declared) {
                for (size_t i = 0; i < options_.key.size(); ++i)
                    if (filters_.contains(options_.key[i]))
                        key.assign(options_.key.begin(), options_.key.begin() + i + 1);
                for (auto& name : key)
                    if (!projection_->GetFieldByName(name))
                        projected.push_back(arrow::field(name, arrow::null()));
            }
            open_ = std::make_unique<OpenPart>(location_, part, arrow::schema(projected));
            for (auto& [name, col] : open_->columns) {
                if (col.code == Enum && col.rows && projection_->GetFieldByName(name)) {
                    auto overlay = location_.domain_overlay;
                    auto file = (!overlay.empty() && fs::exists(overlay / col.domain) ? overlay
                                                                                      : location_.root) /
                                col.domain;
                    domain_names(domains_, file);
                }
            }
            open_->select(location_, domains_, options_.use_sort_order ? filters_ : RangeFilters{}, key);
        }
        if (!open_->ranges.empty() && open_->first == open_->ranges.back().end) {
            open_->ranges.pop_back();
            if (!open_->ranges.empty())
                open_->first = open_->ranges.back().begin;
        }
        if (open_->ranges.empty()) {
            open_.reset();
            ++index_;
            continue;
        }
        auto n = std::min<uint64_t>(options_.block_rows, open_->ranges.back().end - open_->first);
        auto first = open_->first;
        open_->first += n;
        scanned_ += n;
        require(!options_.max_rows || scanned_ <= uint64_t(options_.max_rows),
                "kdb scan exceeds max_rows_to_read");
        auto read = [&](const std::string& name, const arrow::Int32Array* indices) {
            std::shared_ptr<arrow::Array> values;
            try {
                if (name == location_.partition)
                    values = get(arrow::MakeArrayFromScalar(*location_.key(part.value),
                                                            indices ? indices->length() : n));
                else
                    values = open_->columns.at(name).read(first, n, location_, domains_, indices,
                                                          options_.repeated_bytes);
            } catch (const std::exception& e) {
                throw std::runtime_error((part.path / name).string() + ": " + e.what());
            }
            auto field = projection_->GetFieldByName(name);
            if (field && location_.declared && !field->type()->Equals(values->type()))
                values = get(arrow::compute::Cast(*values, field->type()));
            require(!field || field->nullable() || !values->null_count(),
                    "NOT NULL violated in kdb column: " + name);
            if (options_.max_bytes) {
                bytes_read_ += get(arrow::util::ReferencedBufferSize(*values));
                require(bytes_read_ <= uint64_t(options_.max_bytes),
                        "kdb scan exceeds max_bytes_to_read");
            }
            return values;
        };
        // Evaluate pushed predicates before decoding the projected payload.
        // The final temporary column tracks the original row numbers.
        Batch kept;
        const arrow::Int32Array* indices = nullptr;
        if (options_.filter && !filters_.empty()) {
            arrow::FieldVector fields;
            arrow::ArrayVector data;
            arrow::Int32Builder ids;
            check(ids.Reserve(n));
            for (uint64_t i = 0; i < n; ++i)
                ids.UnsafeAppend(int32_t(i));
            auto selected = std::static_pointer_cast<arrow::Int32Array>(get(ids.Finish()));
            auto cost = [&](const std::string& name) -> size_t {
                if (name == location_.partition)
                    return 0;
                const auto& col = open_->columns.at(name);
                return col.side || col.serialized ? 64 : col.stride;
            };
            std::vector<std::string> order;
            for (auto& [name, _] : filters_)
                order.push_back(name);
            std::stable_sort(order.begin(), order.end(),
                             [&](auto& a, auto& b) { return cost(a) < cost(b); });
            for (auto& name : order) {
                auto array = read(name, selected->length() == int64_t(n) ? nullptr : selected.get());
                fields.push_back(arrow::field(name, array->type()));
                data.push_back(array);
                // A point range can rule out rows before a more expensive
                // predicate column is decoded. The complete VGI expression
                // still decides which of the remaining rows actually match.
                if (cost(name) >= cost(order.back()))
                    continue;
                arrow::Int32Builder keep;
                check(keep.Reserve(array->length()));
                const auto& match = filters_.at(name);
                for (int64_t i = 0; i < array->length(); ++i) {
                    auto value = get(array->GetScalar(i));
                    if (match(*value, *value))
                        keep.UnsafeAppend(int32_t(i));
                }
                if (keep.length() == array->length())
                    continue;
                auto offsets = get(keep.Finish());
                selected = std::static_pointer_cast<arrow::Int32Array>(
                    get(arrow::compute::Take(*selected, *offsets)));
                if (!selected->length())
                    break;
                for (auto& col : data)
                    col = get(arrow::compute::Take(*col, *offsets));
            }
            if (!selected->length())
                continue;
            fields.push_back(arrow::field("", arrow::int32(), false));
            data.push_back(selected);
            kept = options_.filter(
                arrow::RecordBatch::Make(arrow::schema(fields), selected->length(), std::move(data)));
            if (!kept->num_rows())
                continue;
            if (kept->num_rows() != int64_t(n))
                indices =
                    &dynamic_cast<const arrow::Int32Array&>(*kept->column(kept->num_columns() - 1));
        }
        arrow::ArrayVector arrays;
        for (auto& field : projection_->fields()) {
            auto selected = kept ? kept->GetColumnByName(field->name()) : nullptr;
            arrays.push_back(selected ? selected : read(field->name(), indices));
        }
        return arrow::RecordBatch::Make(projection_, kept ? kept->num_rows() : n, std::move(arrays));
    }
    return nullptr;
}
} // namespace kdb
