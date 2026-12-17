#include "catalog.h"
#include "values.h"
#include <algorithm>
#include <arrow/compute/cast.h>
#include <arrow/ipc/api.h>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <fcntl.h>
#include <fstream>
#include <lz4.h>
#include <lz4hc.h>
#include <numeric>
#include <snappy.h>
#include <sys/file.h>
#include <unistd.h>
#include <unordered_map>
#include <zlib.h>
#include <zstd.h>

namespace kdb {
void publish_path(const fs::path& stage, const fs::path& target, bool append) {
#ifdef __APPLE__
    int result = renamex_np(stage.c_str(), target.c_str(), append ? RENAME_SWAP : RENAME_EXCL);
#elif defined(__linux__)
    int result = renameat2(AT_FDCWD, stage.c_str(), AT_FDCWD, target.c_str(),
                           append ? RENAME_EXCHANGE : RENAME_NOREPLACE);
#else
#error "vgi-kdb-files requires atomic directory exchange on macOS or Linux"
#endif
    if (result)
        throw std::system_error(errno, std::generic_category(), "publish " + target.string());
}

namespace {
// Publish a complete table in one rename. An append builds a private copy
// and swaps it for the original. Readers with open mappings retain old data.
struct Publication {
    fs::path target, stage;
    int lock = -1;
    bool append;
    Publication(fs::path dest, bool existing) : target(std::move(dest)), append(existing) {
        if (target.filename().empty())
            target = target.parent_path();
        check_name(target.filename().string());
        require(target.string().find('\0') == std::string::npos, "invalid destination");
        auto parent = fs::canonical(fs::absolute(target).parent_path());
        check_path(parent);
        target = parent / target.filename();
        check_path(target);
        auto pattern = (parent / ".vgi-kdb-XXXXXX").string();
        lock = ::open(parent.c_str(), O_RDONLY | O_DIRECTORY);
        if (lock < 0 || flock(lock, LOCK_EX) != 0 || !mkdtemp(pattern.data())) {
            auto ec = errno;
            if (lock >= 0)
                ::close(lock);
            throw std::system_error(ec, std::generic_category(), "stage kdb table");
        }
        stage = pattern;
    }
    ~Publication() {
        std::error_code ec;
        if (!stage.empty())
            fs::remove_all(stage, ec);
        ::close(lock);
    }
    void publish() {
        publish_path(stage, target, append);
        if (!append)
            stage.clear();
    }
};

std::ofstream output(const fs::path& path, bool append = false) {
    std::ofstream file;
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file.open(path, std::ios::binary | (append ? std::ios::app : std::ios::trunc));
    return file;
}
template <class T> void put(std::ostream& out, T value) {
    out.write(reinterpret_cast<const char*>(&value), sizeof(T));
}

unsigned codec_id(const std::string& name) {
    if (name == "none")
        return 0;
    if (name == "q")
        return 1;
    if (name == "gzip")
        return 2;
    if (name == "snappy")
        return 3;
    if (name == "lz4")
        return 4;
    if (name == "zstd")
        return 5;
    throw std::runtime_error("unknown kdb compression_method: " + name);
}

// Encode the q IPC block header and groups of up to eight literals or
// overlapping back-references, following the decoder's dictionary updates.
size_t pack_ipc(Bytes src, char* dst) {
    std::array<size_t, 256> offsets;
    offsets.fill(SIZE_MAX);
    std::memset(dst, 0, 12);
    dst[0] = dst[2] = 1;
    uint32_t total = src.size() + 8;
    std::memcpy(dst + 8, &total, 4);
    auto key = [&](size_t i) { return uint8_t(src[i] ^ src[i + 1]); };
    size_t pos = 0, next = 0;
    uint32_t written = 12;
    while (pos < src.size()) {
        auto& flags = dst[written++];
        flags = 0;
        for (unsigned bit = 1; bit < 256 && pos < src.size(); bit <<= 1) {
            auto code = pos + 1 < src.size() ? key(pos) : 0;
            auto from = offsets[code];
            size_t count = 0;
            if (from != SIZE_MAX)
                while (count < 257 && pos + count < src.size() && src[from + count] == src[pos + count])
                    ++count;
            if (count >= 3) {
                flags |= bit;
                dst[written++] = char(code);
                dst[written++] = char(count - 2);
                pos += 2;
            } else
                dst[written++] = src[pos++];
            while (next + 1 < pos) {
                offsets[key(next)] = next;
                ++next;
            }
            if (count >= 3)
                next = pos += count - 2;
        }
    }
    std::memcpy(dst + 4, &written, 4);
    return written;
}

// Compress staged columns independently. Retain raw blocks when a codec
// would expand them, as signaled by codec zero in the block directory.
void check_compression(unsigned codec, int64_t size, int64_t level) {
    require(codec <= 5 && size >= 4096 && size <= 1048576 && std::has_single_bit(uint64_t(size)),
            "compression_block_size must be a power of two from 4096 to 1048576");
    auto max = codec == 2 ? 9 : codec == 4 ? 16 : codec == 5 ? 22 : 0;
    require(level >= 0 && level <= max, "invalid compression_level for selected kdb codec");
}
void compress_column(const fs::path& path, unsigned codec, uint64_t block_size, uint8_t level) {
    check_compression(codec, block_size, level);
    auto source = File(path);
    auto tmp = path.parent_path() / ".compressed";
    auto out = output(tmp);
    out << "kxzipped";
    std::vector<std::pair<uint32_t, uint32_t>> directory;
    std::string encoded(2 * block_size, '\0');
    if (!level)
        level = codec == 2 ? 6 : codec == 4 ? 9 : codec == 5 ? 3 : 0;
    for (uint64_t pos = 0; pos < source.size(); pos += block_size) {
        auto b = source.read(pos, std::min(block_size, source.size() - pos));
        auto input = bytes(b);
        size_t n = encoded.size();
        switch (codec) {
            case 1:
                n = pack_ipc(input, encoded.data());
                break;
            case 2: {
                uLongf count = n;
                require(compress2(reinterpret_cast<Bytef*>(encoded.data()), &count, b->data(),
                                  input.size(), level) == Z_OK,
                        "zlib encoding failed");
                n = count;
                break;
            }
            case 3:
                snappy::RawCompress(input.data(), input.size(), encoded.data(), &n);
                break;
            case 4:
                n = level ? LZ4_compress_HC(input.data(), encoded.data(), input.size(), encoded.size(),
                                            level)
                          : LZ4_compress_default(input.data(), encoded.data(), input.size(),
                                                 encoded.size());
                break;
            case 5:
                n = ZSTD_compress(encoded.data(), n, input.data(), input.size(), level);
                break;
        }
        require(n > 0 && n <= encoded.size(), "compression failed");
        bool smaller = n < input.size();
        auto stored = smaller ? Bytes(encoded.data(), n) : input;
        out.write(stored.data(), stored.size());
        directory.emplace_back(stored.size(), smaller ? codec : 0);
    }
    uint64_t end = out.tellp();
    put(out, uint32_t(3));
    put(out, uint32_t(codec | (level << 8)));
    put(out, source.size());
    put(out, end);
    put(out, block_size);
    for (auto [length, method] : directory) {
        put(out, length);
        put(out, method);
    }
    put(out, uint64_t(directory.size()));
    out.close();
    fs::permissions(tmp, fs::status(path).permissions());
    fs::rename(tmp, path);
}

void write_names(const fs::path& file, const std::vector<std::string>& names) {
    auto out = output(file);
    out.write("\xff\x01\x0b\0", 4);
    put(out, int32_t(0));
    for (const auto& name : names)
        out.write(name.c_str(), name.size() + 1);
    out.close();
}

std::string header(unsigned code) {
    if (code == AnyMap || code == Enum) {
        std::string page(4096, 0);
        page[0] = page[4080] = char(0xfd);
        page[1] = 0x20;
        if (code == Enum)
            page.replace(16, 3, "sym");
        page[4081] = code == AnyMap;
        page[4082] = char(code);
        return page;
    }
    std::string h(16, 0);
    h[0] = char(0xfe);
    h[1] = 0x20;
    h[2] = char(code);
    return h;
}

unsigned type_code(const Type& type, unsigned depth = 0) {
    require(depth <= 17, "kdb list nesting exceeds 17 levels");
    switch (type->id()) {
        case arrow::Type::BOOL:
            return Bool;
        case arrow::Type::UINT8:
            return Byte;
        case arrow::Type::INT8:
        case arrow::Type::INT16:
            return Short;
        case arrow::Type::UINT16:
        case arrow::Type::INT32:
            return Int;
        case arrow::Type::UINT32:
        case arrow::Type::UINT64:
        case arrow::Type::INT64:
            return Long;
        case arrow::Type::FLOAT:
            return Real;
        case arrow::Type::DOUBLE:
            return Float;
        case arrow::Type::DATE32:
            return Date;
        case arrow::Type::TIMESTAMP:
            return Timestamp;
        case arrow::Type::TIME64:
            return Time;
        case arrow::Type::STRING:
            require(depth <= 16, "kdb array of strings exceeds 16 levels");
            return AnyMap;
        case arrow::Type::LIST: {
            type_code(static_cast<const arrow::ListType&>(*type).value_type(), depth + 1);
            return AnyMap;
        }
        default:
            throw std::runtime_error("unsupported kdb output type: " + type->ToString());
    }
}

template <class A> auto value(const arrow::Array& a, int64_t row) {
    return static_cast<const A&>(a).Value(row);
}
template <class A> void numeric(std::ostream& out, const arrow::Array& a, int64_t row) {
    using T = typename A::value_type;
    if (a.IsNull(row)) {
        if constexpr (std::is_floating_point_v<T>)
            put(out, std::numeric_limits<T>::quiet_NaN());
        else
            put(out, std::numeric_limits<T>::min());
    } else {
        auto v = value<A>(a, row);
        if constexpr (std::is_floating_point_v<T>) {
            if (std::isnan(v) && !clickhouse_nulls())
                throw std::runtime_error("NaN is reserved for kdb NULL");
        } else if (v == std::numeric_limits<T>::min()) {
            require(clickhouse_nulls(), "integer minimum is reserved for kdb NULL");
            ++v;
        }
        put(out, v);
    }
}

void write_value(std::ostream& out, const arrow::Array& a, int64_t row, unsigned code) {
    bool missing = a.IsNull(row);
    switch (code) {
        case Bool:
        case Byte:
            if (missing && clickhouse_nulls())
                return put(out, uint8_t(0));
            if (missing)
                throw std::runtime_error("kdb boolean and byte cannot represent NULL");
            return put(out, code == Bool ? uint8_t(value<arrow::BooleanArray>(a, row))
                                         : value<arrow::UInt8Array>(a, row));
        case Short:
            if (a.type_id() == arrow::Type::INT8)
                return put(out, missing ? int16_t(INT16_MIN) : int16_t(value<arrow::Int8Array>(a, row)));
            return numeric<arrow::Int16Array>(out, a, row);
        case Int:
            if (a.type_id() == arrow::Type::UINT16)
                return put(out, missing ? INT32_MIN : int32_t(value<arrow::UInt16Array>(a, row)));
            return numeric<arrow::Int32Array>(out, a, row);
        case Timespan:
        case Long:
            if (a.type_id() == arrow::Type::UINT32)
                return put(out, missing ? INT64_MIN : int64_t(value<arrow::UInt32Array>(a, row)));
            if (a.type_id() == arrow::Type::UINT64) {
                auto v = missing ? 0 : value<arrow::UInt64Array>(a, row);
                require(v <= INT64_MAX, "unsigned integer exceeds kdb long");
                return put(out, missing ? INT64_MIN : int64_t(v));
            }
            return numeric<arrow::Int64Array>(out, a, row);
        case Real:
            return numeric<arrow::FloatArray>(out, a, row);
        case Float:
            return numeric<arrow::DoubleArray>(out, a, row);
        case Char: {
            if (missing)
                return put(out, char(' '));
            auto text = static_cast<const arrow::StringArray&>(a).GetView(row);
            require(text.size() == 1 && (clickhouse_nulls() || text[0] != ' '),
                    "expected one non-space byte for kdb char");
            out.put(text[0]);
            return;
        }
        case Guid: {
            std::array<char, 16> uuid{};
            if (!missing) {
                auto text = static_cast<const arrow::StringArray&>(a).GetView(row);
                require(text.size() == 36, "invalid kdb guid");
                size_t pos = 0;
                for (size_t i = 0; i < uuid.size(); ++i) {
                    if (i == 4 || i == 6 || i == 8 || i == 10)
                        require(text[pos++] == '-', "invalid kdb guid");
                    unsigned char byte = 0;
                    auto ptr = text.data() + pos;
                    auto [end, err] = std::from_chars(ptr, ptr + 2, byte, 16);
                    require(err == std::errc{} && end == ptr + 2, "invalid kdb guid");
                    uuid[i] = char(byte);
                    pos += 2;
                }
                require(clickhouse_nulls() || uuid != std::array<char, 16>{},
                        "zero guid is reserved for kdb NULL");
            }
            out.write(uuid.data(), uuid.size());
            return;
        }
        case Month: {
            using namespace std::chrono;
            if (missing)
                return put(out, INT32_MIN);
            auto d = sys_days(days(value<arrow::Date32Array>(a, row)));
            year_month_day date{d};
            require(date.ok() && sys_days(date) == d && unsigned(date.day()) == 1,
                    "kdb month requires the first day of the month");
            return put(out, int32_t((int(date.year()) - 2000) * 12 + int(unsigned(date.month())) - 1));
        }
        case DateTime: {
            if (missing)
                return put(out, std::numeric_limits<double>::quiet_NaN());
            auto ms = value<arrow::TimestampArray>(a, row);
            auto days = (double(ms) - epoch_ns / 1000000) / 86400000.;
            require(ms > -9.22e15 && ms < 9.22e15 &&
                        std::round(days * 86400000.) + epoch_ns / 1000000 == ms,
                    "kdb datetime loses precision");
            return put(out, days);
        }
        case Date: {
            if (missing)
                return put(out, INT32_MIN);
            int64_t d = value<arrow::Date32Array>(a, row) - epoch_days;
            if (d <= INT32_MIN || d >= INT32_MAX - epoch_days)
                throw std::runtime_error("date out of range");
            return put(out, int32_t(d));
        }
        case Timestamp: {
            if (missing)
                return put(out, INT64_MIN);
            auto unit = static_cast<const arrow::TimestampType&>(*a.type()).unit();
            constexpr int64_t scales[] = {1000000000, 1000000, 1000, 1};
            int64_t ns;
            if (__builtin_mul_overflow(value<arrow::TimestampArray>(a, row), scales[unit], &ns) ||
                ns <= INT64_MIN + epoch_ns || ns == INT64_MAX)
                throw std::runtime_error("timestamp out of range");
            return put(out, ns - epoch_ns);
        }
        case Minute:
        case Second:
        case Time: {
            if (missing)
                return put(out, INT32_MIN);
            auto t = value<arrow::Time64Array>(a, row);
            int64_t scale =
                static_cast<const arrow::Time64Type&>(*a.type()).unit() == arrow::TimeUnit::NANO
                    ? 1000000
                    : 1000;
            if (t < 0 || t / scale >= 86400000)
                throw std::runtime_error("kdb time outside a day");
            scale *= code == Minute ? 60000 : code == Second ? 1000 : 1;
            require(t % scale == 0, "kdb time requires millisecond precision or the native unit");
            return put(out, int32_t(t / scale));
        }
        default:
            throw std::runtime_error("invalid output code");
    }
}

// Local symbol lists use int32 slots into the column's ## file, independent
// of the database-wide domain used by top-level enumerations.
class ListSymbols {
    fs::path path_;
    std::vector<std::string> names_;
    std::unordered_map<std::string, int32_t> index_;
    size_t original_ = 0;

public:
    explicit ListSymbols(const fs::path& path)
        : path_(path), names_(symbols(path)), original_(names_.size()) {
        require(original_ <= INT32_MAX, "kdb list domain too large");
        for (size_t i = 0; i < original_; ++i)
            index_.emplace(names_[i], i);
    }
    int32_t intern(const arrow::StringArray& a, int64_t i) {
        std::string name = a.IsNull(i) ? "" : a.GetString(i);
        require(name.find('\0') == Bytes::npos, "embedded NUL in list symbol");
        require(names_.size() <= INT32_MAX, "kdb list domain too large");
        auto [it, add] = index_.emplace(name, names_.size());
        if (add)
            names_.push_back(std::move(name));
        return it->second;
    }
    void finish() {
        if (names_.size() == original_)
            return;
        require(!File(path_).block_size(), "compressed list domain cannot be extended");
        auto out = output(path_, true);
        for (size_t i = original_; i < names_.size(); ++i)
            out.write(names_[i].c_str(), names_[i].size() + 1);
        out.close();
    }
};

// A mapped list stores parent references before the objects they name.
// Backpatch the reserved slots after encoding each child, so a large cell
// doesn't need a second in-memory copy.
uint64_t write_cell(std::ostream& arena, const arrow::Array& a, int64_t row, ListSymbols* symbols,
                    unsigned leaf = 0, unsigned depth = 0) {
    require(depth <= 16, "kdb list nesting exceeds 17 levels");
    require(!a.IsNull(row) || (clickhouse_nulls() && a.type_id() == arrow::Type::STRING),
            "NULL list or string cannot be written as a kdb vector");
    bool text = a.type_id() == arrow::Type::STRING;
    Bytes chars;
    std::shared_ptr<arrow::Array> items;
    if (text)
        chars = a.IsNull(row) ? Bytes{} : static_cast<const arrow::StringArray&>(a).GetView(row);
    else {
        require(a.type_id() == arrow::Type::LIST, "expected a list or string");
        items = static_cast<const arrow::ListArray&>(a).value_slice(row);
    }
    bool enumerated = !text && symbols && items->type_id() == arrow::Type::STRING;
    unsigned code = text                                    ? unsigned(Char)
                    : enumerated                            ? unsigned(Symbol)
                    : items->type_id() == arrow::Type::LIST ? unsigned(AnyMap)
                    : leaf && leaf != Char && leaf != Enum  ? leaf
                                                            : type_code(items->type());
    uint64_t count = text ? chars.size() : items->length();
    auto align = [&](size_t n) {
        while (size_t(arena.tellp()) % n)
            arena.put(0);
    };
    bool small = code != AnyMap && count * (code == Symbol ? 4 : width(code)) <= 95;
    if (!small)
        align(16);
    uint64_t pos = uint64_t(arena.tellp()) - 4096;
    require(pos < (UINT64_C(1) << 56), "kdb arena offset overflow");
    if (small) {
        arena.put(char(127 + code));
        arena.put(char(count));
        pos |= UINT64_C(1) << 56;
    } else {
        put(arena, uint64_t(0xfb) | (uint64_t(code) << 16) | (UINT64_C(1) << 32));
        put(arena, count);
    }
    if (code == AnyMap) {
        auto base = arena.tellp();
        for (uint64_t i = 0; i < count; ++i)
            put(arena, uint64_t{0});
        std::vector<uint64_t> refs;
        refs.reserve(count);
        for (uint64_t i = 0; i < count; ++i)
            refs.push_back(write_cell(arena, *items, i, symbols, leaf, depth + 1));
        auto end = arena.tellp();
        arena.seekp(base);
        for (auto ref : refs)
            put(arena, ref);
        arena.seekp(end);
    } else if (text)
        arena.write(chars.empty() ? "" : chars.data(), count);
    else if (enumerated) {
        for (uint64_t i = 0; i < count; ++i)
            put(arena, symbols->intern(static_cast<const arrow::StringArray&>(*items), i));
    } else {
        for (uint64_t i = 0; i < count; ++i)
            write_value(arena, *items, i, code);
    }
    if (!small && code != AnyMap)
        align(8);
    return pos;
}

void write_mapped(const fs::path& path, std::ostream& refs, const arrow::Array& a,
                  const std::vector<int64_t>& rows, unsigned leaf = 0) {
    auto names = path.string() + "##";
    std::optional<ListSymbols> symbols;
    if (leaf == Enum || (!leaf && fs::exists(names)))
        symbols.emplace(names);
    std::ofstream arena;
    arena.exceptions(std::ios::failbit | std::ios::badbit);
    arena.open(path.string() + "#", std::ios::binary | std::ios::in | std::ios::ate);
    for (auto row : rows)
        put(refs, write_cell(arena, a, row, symbols ? &*symbols : nullptr, leaf));
    arena.close();
    if (symbols)
        symbols->finish();
}

std::string partition_name(const std::string& key, const arrow::Array& a, int64_t row) {
    using namespace std::chrono;
    require(!a.IsNull(row), "NULL partition key");
    char buf[32];
    if (key == "date" || key == "month") {
        require(a.type_id() == arrow::Type::DATE32, "date/month partition needs a DATE");
        auto days_since_epoch = value<arrow::Date32Array>(a, row);
        require(days_since_epoch >= -719528 && days_since_epoch < 2932897,
                "partition date out of range");
        year_month_day date{sys_days{days{days_since_epoch}}};
        require(key == "date" || unsigned(date.day()) == 1, "month partition needs the first day");
        std::snprintf(buf, sizeof(buf), "%04d.%02u.%02u", int(date.year()), unsigned(date.month()),
                      unsigned(date.day()));
        return std::string(buf, key == "date" ? 10 : 7);
    }
    require(a.type_id() == arrow::Type::INT64 || a.type_id() == arrow::Type::INT32,
            "integer partition expected");
    int64_t n = a.type_id() == arrow::Type::INT64 ? value<arrow::Int64Array>(a, row)
                                                  : value<arrow::Int32Array>(a, row);
    require(n >= 0, "negative kdb partition");
    if (key == "int")
        return std::to_string(n);
    require(key == "year" && n <= 9999, "invalid year partition");
    std::snprintf(buf, sizeof(buf), "%04d", int(n));
    return buf;
}
using Rows = std::vector<int64_t>;
using KeyColumns = std::vector<std::shared_ptr<arrow::Array>>;

// COPY streams a new table without reopening its files. Retain just the
// previous key per partition to enforce the same boundary as INSERT.
void sort_rows(Rows& rows, const arrow::RecordBatch& batch, const SortKey& order, int partition,
               KeyColumns* previous = nullptr) {
    if (order.empty() || rows.empty())
        return;
    KeyColumns keys;
    for (const auto& name : order) {
        auto i = batch.schema()->GetFieldIndex(name);
        require(i >= 0 && i != partition, "unknown or virtual sort key: " + name);
        auto col = batch.column(i);
        auto type = native_type(col->type());
        if (!type->Equals(col->type()))
            col = get(arrow::compute::Cast(*col, type));
        keys.push_back(col);
    }
    auto less = [&](int64_t a, const KeyColumns& rhs, int64_t b) {
        for (size_t i = 0; i < keys.size(); ++i) {
            int cmp = compare_values(*keys[i], a, *rhs[i], b);
            if (cmp)
                return cmp < 0;
        }
        return false;
    };
    std::stable_sort(rows.begin(), rows.end(), [&](int64_t a, int64_t b) { return less(a, keys, b); });
    if (previous) {
        require(previous->empty() || !less(rows.front(), *previous, 0),
                "COPY would break kdb sort order");
        previous->clear();
        for (auto& column : keys)
            previous->push_back(
                get(arrow::MakeArrayFromScalar(*get(column->GetScalar(rows.back())), 1)));
    }
}
} // namespace

Type native_type(const Type& type) {
    if (type->id() == arrow::Type::LIST)
        return arrow::list(native_type(type->field(0)->type()));
    if (type->id() == arrow::Type::STRING)
        return type;
    return scalar_type(type_code(type));
}

static void validate_contents(const fs::path& source, const std::vector<std::string>& names) {
    std::set<std::string> expected{".d"};
    if (fs::exists(source / schema_hints))
        expected.insert(schema_hints);
    for (auto& field : names) {
        check_name(field);
        require(field.front() != '.' && !field.ends_with('#') && expected.insert(field).second,
                "invalid physical column name");
        expected.insert(field + "#");
        expected.insert(field + "##");
    }
    for (auto& entry : fs::directory_iterator(source))
        require(!entry.is_symlink() && entry.is_regular_file() &&
                    expected.contains(entry.path().filename().string()),
                "unexpected file in kdb table: " + entry.path().string());
}

struct Writer::State {
    Publication dest;
    Schema schema;
    WriteOptions options;
    int partition = -1;
    unsigned codec = 0;
    std::vector<std::string> names;
    std::vector<unsigned> codes;
    std::set<std::string> parts;
    std::vector<std::string> symbols;
    std::unordered_map<std::string, int64_t> positions;

    std::map<std::string, KeyColumns> tails;
    std::set<std::string> local_symbols;
    arrow::FieldVector hints;
    bool done = false;

    State(fs::path target, Schema fields, WriteOptions opts)
        : dest(std::move(target), opts.append), schema(std::move(fields)), options(std::move(opts)) {
        require(schema && schema->num_fields() > 0, "COPY requires a source schema");
        codec = codec_id(options.compression);
        check_compression(codec, options.block_size, options.compression_level);
        if (options.append) {
            require(codec == 0, "compression_method requires a new table");
            require(options.table.empty() && !fs::is_symlink(dest.target) &&
                        fs::is_directory(dest.target),
                    "append requires an existing splayed directory");
        } else if (fs::exists(dest.target)) {
            require(!fs::is_symlink(dest.target) && fs::is_directory(dest.target) &&
                        fs::is_empty(dest.target),
                    "destination already exists: " + dest.target.string());
            dest.append = true;
        }
        if (!options.table.empty()) {
            check_name(options.table);
            require(options.table != "sym" && options.table.front() != '.',
                    "invalid database table name");
        }
        if (!options.partition.empty()) {
            require(options.partition == "year" || options.partition == "int" ||
                        options.partition == "date" || options.partition == "month",
                    "invalid kdb partition column");
            partition = schema->GetFieldIndex(options.partition);
            require(!options.table.empty() && partition >= 0,
                    "partition_column requires table_name and a matching column");
        }
        if (options.partition_field &&
            (options.partition_field->HasMetadata() || !options.partition_field->nullable()))
            hints.push_back(options.partition_field);
        auto remaining = options.symbols;
        auto native = options.native;
        std::set<std::string> unique;
        for (int i = 0; i < schema->num_fields(); ++i) {
            auto field = schema->field(i);
            auto name = field->name();
            check_name(name);
            require(name.front() != '.' && !name.ends_with('#') && unique.insert(name).second,
                    "invalid column: " + name);
            if (i == partition) {
                codes.push_back(0);
                continue;
            }
            names.push_back(name);
            auto code = type_code(field->type());
            if (auto it = native.find(name); it != native.end()) {
                code = it->second;
                require(!remaining.contains(name) && (scalar_type(code)->Equals(field->type()) ||
                                                      ((code == DateTime || code == Timestamp) &&
                                                       field->type()->id() == arrow::Type::TIMESTAMP)),
                        "incompatible SQL type for native q column: " + name);
                native.erase(it);
            }
            if (remaining.erase(name)) {
                auto t = field->type();
                while (t->id() == arrow::Type::LIST)
                    t = t->field(0)->type();
                require(t->id() == arrow::Type::STRING,
                        "symbol column requires VARCHAR or a list of VARCHAR: " + name);
                if (field->type()->id() == arrow::Type::LIST)
                    local_symbols.insert(name);
                else {
                    require(options.catalog || !options.table.empty(),
                            "scalar symbol_columns requires table_name");
                    code = Enum;
                }
            }
            if ((options.catalog && (field->HasMetadata() || !field->nullable())) ||
                (field->type()->id() == arrow::Type::LIST &&
                 type_code(field->type()->field(0)->type()) == AnyMap))
                hints.push_back(field->WithType(native_type(field->type())));
            codes.push_back(code);
        }
        for (const auto& name : options.copy_order) {
            auto index = schema->GetFieldIndex(name);
            require(index >= 0 && index != partition, "unknown or virtual sort key: " + name);
            auto code = codes[index];
            require(options.append || (code != AnyMap && code != Char && code != Guid),
                    "invalid kdb sort key column: " + name);
        }
        require(remaining.empty(), "unknown symbol column");
        require(native.empty(), "unknown native type column");
        require(!names.empty(), "no physical columns to write");
        if (options.append)
            copy_existing();
        else if (partition < 0) {
            parts.insert("");
            create_part("");
        }
    }

    fs::path directory(const std::string& part) const {
        if (options.table.empty())
            return dest.stage;
        return dest.stage / part / options.table;
    }

    void create_part(const std::string& part) {
        auto path = directory(part);
        fs::create_directories(path);
        write_names(path / ".d", names);
        if (!hints.empty()) {
            auto b = get(arrow::ipc::SerializeSchema(*arrow::schema(hints)));
            auto file = output(path / schema_hints);
            file.write(bytes(b).data(), b->size());
            file.close();
        }
        for (int i = 0; i < schema->num_fields(); ++i) {
            if (i == partition)
                continue;
            auto file = path / schema->field(i)->name();
            require(!fs::exists(file), "column names collide on this filesystem: " + file.string());
            auto out = output(file);
            auto h = header(codes[i]);
            if (!options.copy_order.empty() && options.copy_order.front() == schema->field(i)->name())
                h[h.size() - 13] = 1;
            out << h;
            out.close();
            if (local_symbols.contains(schema->field(i)->name()))
                write_names(file.string() + "##", {});
            if (codes[i] == AnyMap) {
                auto arena = output(file.string() + "#");
                auto h = header(AnyMap);
                h[4081] = 0;
                h[4082] = Byte;
                arena << h;
                arena.close();
            }
        }
    }

    void copy_existing() {
        require(kdb::symbols(dest.target / ".d") == names, "append column names or order differ");
        validate_contents(dest.target, names);
        auto existing = describe(locate(dest.target), true);
        for (int i = 0; i < schema->num_fields(); ++i)
            require((schema->field(i)->type()->id() == arrow::Type::LIST &&
                     inspect_column(dest.target / names.at(i)).untyped) ||
                        existing->field(i)->type()->Equals(schema->field(i)->type()) ||
                        existing->field(i)->type()->Equals(native_type(schema->field(i)->type())),
                    "append column type differs: " + names.at(i));
        fs::create_directory(dest.stage / "data");
    }

    void finalize_columns() {
        for (const auto& part : parts)
            for (int i = 0; i < schema->num_fields(); ++i) {
                if (i == partition)
                    continue;
                auto field = schema->field(i);
                auto path = directory(part) / field->name();
                // A zero-row AnyMap has no element from which to infer its type.
                // The old typed-list layout preserves that information on disk.
                if (field->type()->id() == arrow::Type::LIST &&
                    type_code(field->type()->field(0)->type()) != AnyMap &&
                    fs::file_size(path) == 4096) {
                    auto child = static_cast<const arrow::ListType&>(*field->type()).value_type();
                    auto out = output(path);
                    out << header(AnyMap + type_code(child));
                    out.close();
                    fs::resize_file(path.string() + "#", 0);
                }
                if (codec) {
                    compress_column(path, codec, options.block_size, options.compression_level);
                    if (codes[i] == AnyMap)
                        compress_column(path.string() + "#", codec, options.block_size,
                                        options.compression_level);
                }
            }
    }

    int64_t symbol(const arrow::StringArray& array, int64_t row) {
        if (array.IsNull(row))
            return INT64_MIN;
        auto s = array.GetString(row);
        require((clickhouse_nulls() || !s.empty()) && s.find('\0') == std::string::npos,
                "empty and NUL-containing strings are not valid non-null symbols");
        auto [it, added] = positions.emplace(s, symbols.size());
        if (added)
            symbols.push_back(std::move(s));
        return it->second;
    }

    void write(const arrow::RecordBatch& batch) {
        require(!done && batch.schema()->Equals(*schema), "inconsistent COPY schema or closed writer");
        if (options.append) {
            if (!batch.num_rows())
                return;
            auto data = dest.stage / "data";
            auto path = data / dest.target.filename();
            auto loc = locate(fs::exists(path) ? path : dest.target);
            loc.root = dest.target.parent_path();
            loc.domain_overlay = data;
            append_rows(loc, data, batch, options.copy_order);
            return;
        }
        std::map<std::string, std::vector<int64_t>> groups;
        if (partition < 0) {
            auto& all = groups[""];
            all.resize(batch.num_rows());
            std::iota(all.begin(), all.end(), 0);
        } else {
            auto& key = *batch.column(partition);
            for (int64_t i = 0; i < batch.num_rows(); ++i)
                groups[partition_name(options.partition, key, i)].push_back(i);
        }
        for (auto& [part, rows] : groups) {
            if (!options.copy_order.empty())
                sort_rows(rows, batch, options.copy_order, partition, &tails[part]);
            if (partition >= 0 && parts.insert(part).second)
                create_part(part);
            for (int i = 0; i < batch.num_columns(); ++i) {
                if (i == partition)
                    continue;
                auto path = directory(part) / schema->field(i)->name();
                auto out = output(path, true);
                auto values = batch.column(i);
                if (codes[i] == DateTime && !values->type()->Equals(scalar_type(DateTime)))
                    values = get(arrow::compute::Cast(*values, scalar_type(DateTime)));
                auto& a = *values;
                if (codes[i] == AnyMap) {
                    write_mapped(path, out, a, rows);
                } else if (codes[i] == Enum) {
                    for (auto row : rows)
                        put(out, symbol(static_cast<const arrow::StringArray&>(a), row));
                } else {
                    for (auto row : rows)
                        write_value(out, a, row, codes[i]);
                }
                out.close();
            }
        }
    }
};

Writer::Writer(fs::path path, Schema fields, WriteOptions options)
    : state_(std::make_unique<State>(std::move(path), std::move(fields), std::move(options))) {
}
Writer::~Writer() = default;
void Writer::write(const arrow::RecordBatch& batch) {
    try {
        state_->write(batch);
    } catch (...) {
        state_->done = true;
        throw;
    }
}
void Writer::finish() {
    auto& s = *state_;
    require(!s.done, "failed or closed writer");
    s.done = true;
    if (s.options.append) {
        if (!fs::is_empty(s.dest.stage / "data")) {
            try {
                publish_standalone(s.dest.target.parent_path(), s.dest.stage);
            } catch (...) {
                if (fs::exists(s.dest.stage / "publishing"))
                    s.dest.stage.clear();
                throw;
            }
        }
        return;
    }
    if (s.partition >= 0 &&
        (s.parts.empty() ||
         (s.options.partition == "int" &&
          std::all_of(s.parts.begin(), s.parts.end(), [](const auto& p) { return p.size() == 4; })))) {
        // Preserve an explicit integer key when the native directory names
        // alone would look like years. An empty database also needs a schema.
        auto marker = schema_directory(s.options.partition).string();
        s.create_part(marker);
        s.parts.insert(marker);
    }
    if (!s.options.catalog && s.options.symbols.size() > s.local_symbols.size())
        write_names(s.dest.stage / "sym", s.symbols);
    s.finalize_columns();
    s.dest.publish();
}

namespace {

// Reuse the reader's checked column headers. Only affected partitions
// enter the staging area, and subsequent batches append to those copies.
struct Domain {
    std::vector<std::string> names;
    std::unordered_map<std::string, int64_t> index;
    size_t initial = 0;
    explicit Domain(const fs::path& file) : names(symbols(file)), initial(names.size()) {
        for (size_t i = 0; i < names.size(); ++i)
            index.emplace(names[i], i);
    }
    int64_t intern(const arrow::StringArray& values, int64_t row) {
        if (values.IsNull(row))
            return INT64_MIN;
        auto s = values.GetString(row);
        require((clickhouse_nulls() || !s.empty()) && s.find('\0') == std::string::npos,
                "empty and NUL-containing strings are not valid non-null symbols");
        auto [it, added] = index.emplace(s, names.size());
        if (added)
            names.push_back(std::move(s));
        return it->second;
    }
};
using Dictionaries = std::map<fs::path, Domain>;

// Each slot corresponds to one adjacent pair of rows, including the
// boundary with the previous batch. Once an earlier key column differs,
// later columns no longer constrain that pair.
struct KeyOrder {
    bool first = true;
    std::vector<bool> distinct;
    explicit KeyOrder(size_t n) : distinct(n) {}
    void compare(size_t i, bool descending, bool ascending) {
        if (!distinct[i]) {
            require(!descending, "INSERT would break kdb sort order");
            distinct[i] = ascending;
        }
    }
};

template <class ValueAt> bool ordered(size_t n, ValueAt at, KeyOrder* key) {
    auto less = [](auto a, auto b) {
        if constexpr (std::is_floating_point_v<decltype(a)>)
            return !std::isnan(b) && (std::isnan(a) || a < b);
        return a < b;
    };
    bool sorted = true;
    for (size_t i = 1; i < n; ++i) {
        auto previous = at(i - 1), current = at(i);
        bool descending = less(current, previous);
        if (key)
            key->compare(i - 1, descending, less(previous, current));
        sorted = sorted && !descending;
    }
    return sorted;
}

bool sorted_tail(const fs::path& path, const ColumnLayout& col, size_t added,
                 const Dictionaries& domains, KeyOrder* key) {
    if (col.attr != 1 && !key)
        return false;
    if (col.typed_list || col.code == AnyMap || col.code == Guid || col.code == Char) {
        require(!key, "unsupported kdb sort key type: " + path.filename().string());
        return false;
    }
    File file(path);
    auto n = added + (col.rows ? 1 : 0);
    auto length = n * col.stride;
    auto tail = file.read(file.size() - length, length);
    auto data = bytes(tail);
    if (col.code == Enum) {
        auto& domain = domains.at(col.domain).names;
        return ordered(
            n,
            [&](size_t i) -> Bytes {
                auto pos = i * col.stride;
                int64_t index = col.stride == 8 ? load<int64_t>(data, pos) : load<int32_t>(data, pos);
                if (index == (col.stride == 8 ? INT64_MIN : INT32_MIN))
                    return {};
                require(index >= 0 && size_t(index) < domain.size(), "invalid sorted symbol index");
                return domain[index];
            },
            key);
    }
    auto numeric = [&]<class T>(T) {
        return ordered(
            n, [&](size_t i) { return load<T>(data, i * sizeof(T)); }, key);
    };
    if (col.code == Real)
        return numeric(float{});
    if (col.code == Float || col.code == DateTime)
        return numeric(double{});
    if (col.stride == 1)
        return numeric(uint8_t{});
    if (col.stride == 2)
        return numeric(int16_t{});
    if (col.stride == 4)
        return numeric(int32_t{});
    return numeric(int64_t{});
}

void copy_prefix(File& in, const fs::path& path, uint64_t n) {
    auto out = output(path);
    for (uint64_t pos = 0; pos < n; pos += 1048576) {
        auto block = in.read(pos, std::min<uint64_t>(1048576, n - pos));
        out.write(bytes(block).data(), block->size());
    }
    out.close();
}

// Typed lists store cumulative element offsets into a headerless # file.
void write_typed(std::ostream& refs, std::ostream& side, unsigned code, const arrow::Array& a,
                 const Rows& rows) {
    auto w = width(code);
    for (auto row : rows) {
        if (a.IsNull(row) && clickhouse_nulls() && code == Char) {
            put(refs, uint64_t(side.tellp()));
            continue;
        }
        require(!a.IsNull(row), "NULL list or string cannot be written as a kdb vector");
        if (code == Char) {
            auto s = static_cast<const arrow::StringArray&>(a).GetView(row);
            side.write(s.data(), s.size());
        } else {
            auto list = static_cast<const arrow::ListArray&>(a).value_slice(row);
            for (int64_t i = 0; i < list->length(); ++i)
                write_value(side, *list, i, code);
        }
        put(refs, uint64_t(side.tellp()) / w);
    }
}

// A statement can send thousands of small batches. Decompress a modified
// file once and retain the original codec settings for commit. New partitions
// may inherit their layout from another staged partition.
void remember_codec(const fs::path& stage, const fs::path& source, const fs::path& path,
                    const File& file) {
    auto settings = stage.parent_path() / "codecs";
    auto dest = settings / path.lexically_relative(stage);
    if (file.codec()) {
        fs::create_directories(dest.parent_path());
        auto out = output(dest);
        put(out, uint8_t(file.codec()));
        put(out, uint8_t(file.level()));
        put(out, file.block_size());
        out.close();
    } else if (source != path) {
        auto rel = source.lexically_relative(stage);
        if (!rel.empty() && *rel.begin() != ".." && fs::is_regular_file(settings / rel)) {
            fs::create_directories(dest.parent_path());
            fs::copy_file(settings / rel, dest);
        }
    }
}

void extend(const fs::path& source, const fs::path& path, bool fresh, const arrow::Array& a,
            const Rows& rows, const fs::path& root, const fs::path& stage, Dictionaries& domains,
            KeyOrder* order) {
    auto col = inspect_column(source);
    if (col.untyped && a.type_id() == arrow::Type::LIST)
        col.type = a.type();
    require(a.type()->Equals(col.type), "kdb type mismatch for " + source.string() + ": " +
                                            a.type()->ToString() + " vs " + col.type->ToString());
    if (fresh)
        col.rows = 0;
    File in(source);
    uint64_t end = col.start + col.rows * col.stride;
    bool same = source == path;
    if (!same)
        copy_prefix(in, path, end);
    else if (in.block_size()) {
        auto tmp = path.parent_path() / ".unpacked";
        copy_prefix(in, tmp, end);
        fs::rename(tmp, path);
    } else if (end != in.size())
        fs::resize_file(path, end);

    auto out = output(path, true);
    if (col.code == Enum) {
        auto domain = col.domain;
        require(domain.string().front() != '.' && domain != "par.txt", "invalid kdb symbol domain");
        auto f = fs::exists(stage / domain) ? stage / domain : root / domain;
        if (!fs::exists(f)) {
            require(!col.rows && !inspect_column(source).rows,
                    "missing symbol domain for existing rows: " + domain.string());
            f = stage / domain;
            write_names(f, {});
        }
        auto& dict = domains.try_emplace(domain, f).first->second;
        for (auto row : rows) {
            auto id = dict.intern(static_cast<const arrow::StringArray&>(a), row);
            if (col.stride == 8)
                put(out, id);
            else {
                require(id <= INT32_MAX, "legacy kdb domain is too large");
                put(out, id == INT64_MIN ? INT32_MIN : int32_t(id));
            }
        }
    } else if (col.typed_list || col.code == AnyMap) {
        auto dst = fs::path(path.string() + "#");
        File arena(source.string() + "#");
        auto size = fresh ? (col.typed_list ? 0 : 4096) : arena.size();
        if (col.typed_list && !fresh) {
            auto last = col.rows ? load<uint64_t>(bytes(in.read(end - 8, 8))) : 0;
            require(last == size / width(col.code), "inconsistent kdb list length");
        }
        if (!same)
            copy_prefix(arena, dst, size);
        else if (arena.block_size()) {
            auto tmp = path.parent_path() / ".unpacked";
            copy_prefix(arena, tmp, size);
            fs::rename(tmp, dst);
        }
        if (col.typed_list) {
            auto side = output(dst, true);
            side.seekp(0, std::ios::end);
            write_typed(out, side, col.code, a, rows);
            side.close();
        } else {
            type_code(a.type());
            auto names = path.string() + "##";
            if (!same && fs::exists(source.string() + "##")) {
                if (fresh)
                    write_names(names, {});
                else {
                    File original(source.string() + "##");
                    copy_prefix(original, names, original.size());
                    remember_codec(stage, source.string() + "##", names, original);
                }
            }
            write_mapped(path, out, a, rows, col.leaf);
        }
        remember_codec(stage, source.string() + "#", dst, arena);
    } else {
        for (auto row : rows)
            write_value(out, a, row, col.code);
    }
    out.close();
    bool sorted = sorted_tail(path, col, rows.size(), domains, order) &&
                  (col.attr == 1 || (order && order->first && !col.rows));
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file.seekp(col.start - 13);
    file.put(sorted ? 1 : 0);
    file.seekp(col.start - 8);
    // Preserve the zero-as-EOF header convention as well as counted vectors.
    auto old_count = load<uint64_t>(bytes(in.read(col.start - 8, 8)));
    put(file, uint64_t(old_count ? col.rows + rows.size() : 0));
    file.close();
    remember_codec(stage, source, path, in);
    if (!fresh && !same)
        fs::permissions(path, fs::status(source).permissions());
}
} // namespace

void compress_staged(const fs::path& stage) {
    auto settings = stage / "codecs";
    if (!fs::is_directory(settings))
        return;
    for (const auto& entry : fs::recursive_directory_iterator(settings)) {
        if (!entry.is_regular_file())
            continue;
        auto data = File(entry.path()).whole();
        auto path = stage / "data" / entry.path().lexically_relative(settings);
        compress_column(path, load<uint8_t>(bytes(data)), load<uint64_t>(bytes(data), 2),
                        load<uint8_t>(bytes(data), 1));
    }
}

void append_rows(const Location& table, const fs::path& stage, const arrow::RecordBatch& input,
                 const SortKey& order) {
    auto schema = describe(table);
    require(input.num_columns() == schema->num_fields(), "INSERT column count mismatch");
    auto columns = input.columns();
    for (int i = 0; i < input.num_columns(); ++i) {
        auto expected = schema->field(i)->type();
        // Untyped empty lists have no native leaf type until the first
        // typed append. Use the incoming array to disambiguate them.
        if (expected->id() == arrow::Type::STRING && columns[i]->type_id() == arrow::Type::LIST &&
            inspect_column(table.parts.back().path / schema->field(i)->name()).untyped) {
            expected = native_type(columns[i]->type());
            schema = get(schema->SetField(i, schema->field(i)->WithType(expected)));
        }
        if (!columns[i]->type()->Equals(expected)) {
            // DuckDB can supply unsigned values and timestamps with different
            // units. Arrow's checked conversion rejects overflow or truncation.
            columns[i] = get(arrow::compute::Cast(*columns[i], expected));
        }
        require(schema->field(i)->nullable() || columns[i]->null_count() == 0,
                "NOT NULL constraint failed: " + schema->field(i)->name());
    }
    auto converted = arrow::RecordBatch::Make(schema, input.num_rows(), std::move(columns));
    const auto& batch = *converted;
    bool split = !table.partition.empty();
    auto name = table.parts.back().path.filename();
    std::map<std::string, Rows> groups;
    for (int64_t row = 0; row < batch.num_rows(); ++row)
        groups[split ? partition_name(table.partition, *batch.column(0), row) : ""].push_back(row);
    std::map<std::string, fs::path> existing;
    for (auto& part : table.parts) {
        auto key = split ? part.path.parent_path().filename().string() : "";
        existing.emplace(key, part.path);
    }
    Dictionaries domains;
    for (auto& [key, rows] : groups) {
        bool fresh = !existing.contains(key);
        auto source = fresh ? table.parts.back().path : existing.at(key);
        auto dest = stage / key / name;
        require(!fs::is_symlink(source.parent_path()) && !fs::is_symlink(source) &&
                    fs::is_directory(source),
                "INSERT requires a native splayed directory");
        if (fresh) {
            auto path = partition_path(table.root, key, name);
            require(!fs::is_symlink(path.parent_path()) && !fs::is_symlink(path) &&
                        (!fs::exists(path) || (fs::is_directory(path) && fs::is_empty(path))),
                    "existing path for new partition");
        }
        auto names = symbols(source / ".d");
        require(names.size() == size_t(schema->num_fields() - split),
                "partition key shadows a physical column or column count differs");
        validate_contents(source, names);
        if (dest != source) {
            require(fs::create_directories(dest), "conflicting kdb destination");
            fs::copy_file(source / ".d", dest / ".d");
            if (fs::exists(source / schema_hints))
                fs::copy_file(source / schema_hints, dest / schema_hints);
            if (!fresh)
                fs::permissions(dest, fs::status(source).permissions());
        }
        auto local = describe(locate(source), true);
        sort_rows(rows, batch, order, split ? 0 : -1);
        KeyOrder state(rows.size());
        for (size_t i = 0; i < order.size(); ++i) {
            require(i < names.size(), "too many sort columns");
            auto it = std::find(names.begin() + i, names.end(), order[i]);
            require(it != names.end(), "missing or duplicate sort key column: " + order[i]);
            std::iter_swap(names.begin() + i, it);
        }
        size_t position = 0;
        for (const auto& field : names) {
            auto index = schema->GetFieldIndex(field);
            require(index >= int(split) && local->GetFieldByName(field),
                    "mismatched kdb column: " + field);
            extend(source / field, dest / field, fresh, *batch.column(index), rows, table.root, stage,
                   domains, position++ < order.size() ? &state : nullptr);
            state.first = false;
            for (auto suffix : {"#", "##"}) {
                auto extra = field + suffix;
                if (fs::exists(source / extra) && !fs::exists(dest / extra))
                    fs::copy_file(source / extra, dest / extra);
            }
        }
    }
    for (auto& [name, dict] : domains) {
        if (dict.names.size() == dict.initial)
            continue;
        auto file = stage / name;
        if (!fs::exists(file)) {
            File old(table.root / name);
            copy_prefix(old, file, old.size());
            remember_codec(stage, table.root / name, file, old);
        }
        auto out = output(file, true);
        for (size_t i = dict.initial; i < dict.names.size(); ++i)
            out.write(dict.names[i].c_str(), dict.names[i].size() + 1);
        out.close();
    }
}
} // namespace kdb
