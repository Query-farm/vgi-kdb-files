#include "catalog.h"
#include "values.h"
#include <algorithm>
#include <charconv>
#include <chrono>
#include <set>
#include <sstream>

namespace kdb {
namespace {
std::vector<fs::path> segments(const fs::path& root) {
    auto par = root / "par.txt";
    if (!fs::exists(par))
        return {root};
    auto file = File(par);
    require(file.size() <= 1024 * 1024, "par.txt exceeds 1 MiB");
    std::istringstream lines(file.whole()->ToString());
    std::set<fs::path> dirs;
    std::vector<fs::path> ordered;
    for (std::string line; std::getline(lines, line);) {
        line.erase(line.find_last_not_of(" \t\r") + 1);
        if (line.empty())
            continue;
        require(line.find(char(0)) == std::string::npos, "invalid segment name");
        check_path(root / line);
        auto dir = fs::canonical(root / line);
        require(fs::is_directory(dir), "missing segment: " + line);
        require(dirs.insert(dir).second, "duplicate segment: " + line);
        ordered.push_back(dir);
    }
    require(!dirs.empty(), "empty par.txt");
    return ordered;
}

int64_t number(Bytes s) {
    int64_t n;
    auto [end, ec] = std::from_chars(s.begin(), s.end(), n);
    return ec == std::errc{} && end == s.end() && s.front() != '-' ? n : -1;
}

std::string partition(Bytes s, int64_t& value) {
    using namespace std::chrono;
    if ((s.size() == 10 || s.size() == 7) && s[4] == '.' && (s.size() == 7 || s[7] == '.')) {
        auto y = number(s.substr(0, 4)), m = number(s.substr(5, 2));
        auto d = s.size() == 10 ? number(s.substr(8, 2)) : 1;
        year_month_day date{year(int(y)), month(unsigned(m)), day(unsigned(d))};
        if (y < 0 || !date.ok())
            return {};
        value = sys_days(date).time_since_epoch().count();
        return s.size() == 10 ? "date" : "month";
    }
    value = number(s);
    if (value < 0)
        return {};
    return s.size() == 4 ? "year" : "int";
}
} // namespace

// Existing rows in several segments form one logical partition. Like the
// reader, choose the first existing table in path order. New partitions use
// q's .Q.par rule and the original line order in par.txt.
fs::path partition_path(const fs::path& root, const std::string& key, const fs::path& table) {
    auto dirs = segments(root);
    fs::path existing;
    for (const auto& dir : dirs) {
        auto path = dir / key / table;
        if (fs::is_regular_file(path / ".d") && (existing.empty() || path < existing))
            existing = path;
    }
    if (!existing.empty())
        return existing;
    int64_t value;
    auto kind = partition(key, value);
    require(!kind.empty(), "invalid partition directory: " + key);
    if (kind == "date")
        value -= epoch_days;
    if (kind == "month") {
        using namespace std::chrono;
        year_month_day date{sys_days{days(value)}};
        value = (int(date.year()) - 2000) * 12 + int(unsigned(date.month())) - 1;
    }
    auto n = int64_t(dirs.size());
    return dirs[(value % n + n) % n] / key / table;
}

void validate_partition_key(const fs::path& root, const std::string& key) {
    for (const auto& dir : segments(root))
        for (const auto& entry : fs::directory_iterator(dir)) {
            int64_t value;
            auto kind = partition(entry.path().filename().string(), value);
            if (!kind.empty() && entry.is_directory())
                require(key == kind || (key == "int" && kind == "year"),
                        "conflicting database partition kind: " + kind);
        }
    for (auto other : {"date", "month", "year", "int"})
        require(other == key || !fs::exists(root / schema_directory(other)),
                "conflicting partitioned table definition");
}

std::shared_ptr<arrow::Scalar> Location::key(int64_t value) const {
    if (partition == "date" || partition == "month")
        return std::make_shared<arrow::Date32Scalar>(value);
    if (partition == "year")
        return std::make_shared<arrow::Int32Scalar>(value);
    return std::make_shared<arrow::Int64Scalar>(value);
}

// A database may also contain symbol domains, scripts and other application
// files. Only advertise table directories and serialized table objects.
std::set<std::string> discover(const fs::path& database) {
    check_path(database);
    auto root = fs::canonical(database);
    std::set<std::string> names;
    for (auto& entry : fs::directory_iterator(root)) {
        auto name = entry.path().filename().string();
        if (name.front() == '.' || entry.is_symlink())
            continue;
        if (entry.is_directory()) {
            if (fs::is_regular_file(entry.path() / ".d"))
                names.insert(name);
        } else if (entry.is_regular_file() && entry.file_size() >= 4 && name != "par.txt") {
            File file(entry.path());
            if (file.size() < 4)
                continue;
            auto buffer = file.read(0, 4);
            auto h = bytes(buffer);
            if (h.starts_with("\xff\x01") &&
                (h[2] == Table || ((h[2] == Dict || h[2] == 127) && h[3] == Table)))
                names.insert(name);
        }
    }
    for (auto key : {"date", "month", "year", "int"}) {
        auto dir = root / schema_directory(key);
        if (!fs::is_directory(dir) || fs::is_symlink(dir))
            continue;
        for (auto& entry : fs::directory_iterator(dir))
            if (entry.is_directory() && !entry.is_symlink() && fs::is_regular_file(entry.path() / ".d"))
                names.insert(entry.path().filename().string());
    }
    for (auto& segment : segments(root)) {
        for (auto& dir : fs::directory_iterator(segment)) {
            int64_t v;
            if (partition(dir.path().filename().string(), v).empty() || !dir.is_directory())
                continue;
            for (auto& entry : fs::directory_iterator(dir)) {
                if (entry.is_directory() && fs::is_regular_file(entry.path() / ".d"))
                    names.insert(entry.path().filename().string());
            }
        }
    }
    return names;
}

Location locate(fs::path path, const std::optional<std::string>& table) {
    require(!path.empty() && path.string().find('\0') == std::string::npos, "invalid kdb path");
    check_path(path);
    auto root = fs::canonical(path);
    if (!table) {
        require(fs::is_regular_file(root) || fs::is_regular_file(root / ".d"),
                "expected a serialized file or splayed table with .d, use kdb(database, table) for "
                "partitions");
        return {root.parent_path(), {}, {{root}}};
    }
    check_name(*table);
    auto direct = root / *table;
    if (fs::is_regular_file(direct) || fs::is_regular_file(direct / ".d"))
        return {root, {}, {{direct}}};
    Location location{root, {}, {}};
    std::set<fs::path> seen;
    for (const auto& segment : segments(root)) {
        for (const auto& entry : fs::directory_iterator(segment)) {
            auto dir = entry.path() / *table;
            int64_t value = 0;
            auto kind = partition(entry.path().filename().string(), value);
            if (kind.empty() || !entry.is_directory() || !fs::is_regular_file(dir / ".d"))
                continue;
            require(seen.insert(fs::canonical(dir)).second, "duplicate partition: " + dir.string());
            auto& key = location.partition;
            if (key.empty())
                key = kind;
            if ((kind == "int" && key == "year") || (kind == "year" && key == "int"))
                key = "int";
            else
                require(kind == key, "mixed partition kinds in " + root.string());
            location.parts.push_back({dir, value});
        }
    }
    for (std::string key : {"date", "month", "year", "int"}) {
        auto dir = root / schema_directory(key) / *table;
        if (!fs::is_regular_file(dir / ".d"))
            continue;
        require(location.partition.empty() || location.partition == key ||
                    (key == "int" && location.partition == "year"),
                "conflicting kdb partition keys");
        location.partition = key;
        if (location.parts.empty())
            location.parts.push_back({dir, 0});
    }
    require(!location.parts.empty(), "kdb table not found: " + direct.string());
    std::sort(location.parts.begin(), location.parts.end(), [](const Part& a, const Part& b) {
        return std::tie(a.value, a.path) < std::tie(b.value, b.path);
    });
    return location;
}
} // namespace kdb
