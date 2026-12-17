#include "values.h"
#include <chrono>
#include <cmath>

namespace kdb {
namespace {
bool native_sentinels = false;
bool nullable = true;
} // namespace
void set_nullable_numbers(bool enabled) {
    nullable = enabled;
}
bool nullable_numbers() {
    return nullable;
}
void set_clickhouse_nulls(bool enabled) {
    native_sentinels = enabled;
}
bool clickhouse_nulls() {
    return native_sentinels;
}

size_t width(unsigned code) {
    static constexpr uint8_t widths[] = {0, 1, 16, 0, 1, 2, 4, 8, 4, 8, 1, 0, 8, 4, 4, 8, 8, 4, 4, 4};
    require(code < std::size(widths) && widths[code], "unsupported kdb type " + std::to_string(code));
    return widths[code];
}

Type scalar_type(unsigned code) {
    switch (code) {
        case Bool:
            return arrow::boolean();
        case Guid:
        case Char:
        case Symbol:
        case Enum:
            return arrow::utf8();
        case Byte:
            return arrow::uint8();
        case Short:
            return arrow::int16();
        case Int:
            return arrow::int32();
        case Long:
        case Timespan:
            return arrow::int64();
        case Real:
            return arrow::float32();
        case Float:
            return arrow::float64();
        case Timestamp:
            return arrow::timestamp(arrow::TimeUnit::NANO);
        case Month:
        case Date:
            return arrow::date32();
        case DateTime:
            return arrow::timestamp(arrow::TimeUnit::MILLI);
        case Minute:
        case Second:
        case Time:
            return arrow::time64(arrow::TimeUnit::MICRO);
        default:
            throw std::runtime_error("unsupported kdb type " + std::to_string(code));
    }
}

namespace {
template <class Builder, class T, class Convert>
void append(arrow::ArrayBuilder& builder, Bytes data, Convert convert) {
    auto& out = dynamic_cast<Builder&>(builder);
    size_t count = data.size() / sizeof(T);
    check(out.Reserve(count));
    for (size_t i = 0; i < count; ++i) {
        T v = load<T>(data, i * sizeof(T));
        bool missing = false;
        if constexpr (std::is_floating_point_v<T>)
            missing =
                std::isnan(v) && (!native_sentinels || std::is_same_v<Builder, arrow::TimestampBuilder>);
        else if constexpr (std::is_signed_v<T>)
            missing = v == std::numeric_limits<T>::min();
        if (missing && !nullable)
            out.UnsafeAppend(decltype(convert(v)){});
        else if (missing)
            out.UnsafeAppendNull();
        else
            out.UnsafeAppend(convert(v));
    }
}

int32_t month_start(int32_t months) {
    using namespace std::chrono;
    int year_offset = months / 12, m = months % 12;
    if (m < 0) {
        --year_offset;
        m += 12;
    }
    if (native_sentinels && (year_offset < -34767 || year_offset > 30767))
        return year_offset < 0
                   ? int32_t(sys_days(year::min() / January / 1).time_since_epoch().count())
                   : int32_t(sys_days(year::max() / December / 1).time_since_epoch().count());
    require(year_offset >= -34767 && year_offset <= 30767, "kdb month outside calendar range");
    return sys_days(year(2000 + year_offset) / month(m + 1) / 1).time_since_epoch().count();
}

void append_guid(arrow::StringBuilder& out, Bytes data) {
    constexpr char hex[] = "0123456789abcdef";
    char text[36];
    for (size_t start = 0; start < data.size(); start += 16) {
        int j = 0;
        unsigned nonzero = 0;
        for (int i = 0; i < 16; ++i) {
            if (i == 4 || i == 6 || i == 8 || i == 10)
                text[j++] = '-';
            unsigned char byte = data[start + i];
            nonzero |= byte;
            text[j++] = hex[byte >> 4];
            text[j++] = hex[byte & 15];
        }
        check(nonzero || native_sentinels ? out.Append(text, 36) : out.AppendNull());
    }
}
} // namespace

void append_symbol(arrow::ArrayBuilder& builder, Bytes text) {
    check(text.empty() && !native_sentinels ? builder.AppendNull()
                                            : dynamic_cast<arrow::StringBuilder&>(builder).Append(text));
}

void append_enum(arrow::ArrayBuilder& builder, Bytes values, size_t stride,
                 std::vector<std::string>& names, const fs::path& path) {
    for (size_t i = 0; i < values.size(); i += stride) {
        int64_t index = stride == 8 ? load<int64_t>(values, i) : load<int32_t>(values, i);
        if (index == (stride == 8 ? INT64_MIN : INT32_MIN))
            append_symbol(builder, "");
        else {
            // A later partition may have been published with new symbol IDs.
            if (index >= 0 && uint64_t(index) >= names.size()) {
                auto updated = symbols(path);
                require(updated.size() >= names.size() &&
                            std::equal(names.begin(), names.end(), updated.begin()),
                        "kdb symbol domain changed during scan");
                names = std::move(updated);
            }
            if (index < 0 || uint64_t(index) >= names.size())
                throw std::runtime_error("kdb symbol index out of range: " + std::to_string(index));
            append_symbol(builder, names[index]);
        }
    }
}

void append_values(arrow::ArrayBuilder& out, unsigned code, Bytes data) {
    const auto identity = [](auto v) { return v; };
    switch (code) {
        case Bool:
            return append<arrow::BooleanBuilder, uint8_t>(out, data, [](uint8_t b) {
                if (b > 1)
                    throw std::runtime_error("invalid kdb boolean");
                return b != 0;
            });
        case Guid:
            return append_guid(dynamic_cast<arrow::StringBuilder&>(out), data);
        case Byte:
            return append<arrow::UInt8Builder, uint8_t>(out, data, identity);
        case Short:
            return append<arrow::Int16Builder, int16_t>(out, data, identity);
        case Int:
            return append<arrow::Int32Builder, int32_t>(out, data, identity);
        case Long:
        case Timespan:
            return append<arrow::Int64Builder, int64_t>(out, data, identity);
        case Real:
            return append<arrow::FloatBuilder, float>(out, data, identity);
        case Float:
            return append<arrow::DoubleBuilder, double>(out, data, identity);
        case Char: {
            auto& strings = dynamic_cast<arrow::StringBuilder&>(out);
            for (char c : data)
                check(c == ' ' && !native_sentinels ? strings.AppendNull() : strings.Append(&c, 1));
            return;
        }
        case Timestamp:
            return append<arrow::TimestampBuilder, int64_t>(out, data, [](int64_t n) {
                if (native_sentinels && n >= INT64_MAX - epoch_ns)
                    return int64_t(INT64_MAX - 1);
                if (n > INT64_MAX - epoch_ns)
                    throw std::runtime_error("kdb timestamp exceeds TIMESTAMP_NS range");
                return n + epoch_ns;
            });
        case Month:
            return append<arrow::Date32Builder, int32_t>(out, data, month_start);
        case Date:
            return append<arrow::Date32Builder, int32_t>(out, data, [](int32_t d) {
                if (native_sentinels && d >= INT32_MAX - epoch_days)
                    return int32_t(INT32_MAX - 1);
                if (d >= INT32_MAX - epoch_days)
                    throw std::runtime_error("kdb date exceeds DATE range");
                return int32_t(d + epoch_days);
            });
        case DateTime:
            return append<arrow::TimestampBuilder, double>(out, data, [](double days) {
                double ms = std::round(days * 86400000.) + epoch_ns / 1000000;
                if (native_sentinels)
                    ms = std::clamp(ms, -9223372036854775., 9223372036854775.);
                else if (!(ms > -9.22e15 && ms < 9.22e15))
                    throw std::runtime_error("kdb datetime exceeds timestamp range");
                return int64_t(ms);
            });
        case Minute:
        case Second:
        case Time: {
            int64_t scale = code == Minute ? 60000000 : code == Second ? 1000000 : 1000;
            return append<arrow::Time64Builder, int32_t>(out, data, [scale](int32_t v) {
                int64_t us = v * scale;
                if (native_sentinels)
                    return std::clamp<int64_t>(us, 0, 86400000000LL - scale);
                if (us < 0 || us >= 86400000000LL)
                    throw std::runtime_error("kdb time outside a day");
                return us;
            });
        }
        default:
            throw std::runtime_error("unsupported kdb values");
    }
}
// Native ascending keys compare NULL before non-null values and symbols
// by text bytes. Compare array values directly, without allocating scalars.
int compare_values(const arrow::Array& left, int64_t i, const arrow::Array& right, int64_t j) {
    if (left.IsNull(i) || right.IsNull(j))
        return int(right.IsNull(j)) - int(left.IsNull(i));
    require(left.type_id() == right.type_id(), "incompatible kdb sort key types");
    auto compare = [&]<typename A>() {
        auto a = static_cast<const A&>(left).GetView(i);
        auto b = static_cast<const A&>(right).GetView(j);
        if constexpr (std::is_floating_point_v<decltype(a)>)
            if (std::isnan(a) || std::isnan(b))
                return int(std::isnan(b)) - int(std::isnan(a));
        return int(a > b) - int(a < b);
    };
    switch (left.type_id()) {
        case arrow::Type::BOOL:
            return compare.operator()<arrow::BooleanArray>();
        case arrow::Type::UINT8:
            return compare.operator()<arrow::UInt8Array>();
        case arrow::Type::INT16:
            return compare.operator()<arrow::Int16Array>();
        case arrow::Type::INT32:
            return compare.operator()<arrow::Int32Array>();
        case arrow::Type::INT64:
            return compare.operator()<arrow::Int64Array>();
        case arrow::Type::FLOAT:
            return compare.operator()<arrow::FloatArray>();
        case arrow::Type::DOUBLE:
            return compare.operator()<arrow::DoubleArray>();
        case arrow::Type::STRING:
            return compare.operator()<arrow::StringArray>();
        case arrow::Type::TIME64:
            return compare.operator()<arrow::Time64Array>();
        case arrow::Type::TIMESTAMP:
            return compare.operator()<arrow::TimestampArray>();
        case arrow::Type::DATE32:
            return compare.operator()<arrow::Date32Array>();
        default:
            throw std::runtime_error("unsupported kdb sort key type");
    }
}
} // namespace kdb
