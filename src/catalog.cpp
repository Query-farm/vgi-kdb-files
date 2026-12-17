#include "catalog.h"
#include <algorithm>
#include <fcntl.h>
#include <fstream>
#include <sys/file.h>
#include <unistd.h>

namespace kdb {
namespace {
// A publisher holds the exclusive root lock until it removes its staging
// directory. A marker still present under our lock means publication or undo
// was interrupted. Only an operator can decide which set of files to keep.
void check_publication(const fs::path& root) {
    for (const auto& entry : fs::directory_iterator(root)) {
        auto name = entry.path().filename().string();
        if (!name.starts_with(".vgi-kdb-tx-") &&
            !(name.starts_with(".vgi-kdb-") && name.size() == sizeof(".vgi-kdb-XXXXXX") - 1))
            continue;
        if (!entry.is_symlink() && entry.is_directory())
            require(!fs::exists(entry.path() / "publishing"),
                    "interrupted kdb publication, preserve backups and inspect " +
                        entry.path().string());
    }
}

struct Lock {
    int fd;
    explicit Lock(const fs::path& root, int mode = LOCK_EX)
        : fd(::open(root.c_str(), O_RDONLY | O_DIRECTORY)) {
        if (fd < 0 || flock(fd, mode) != 0) {
            int error = errno;
            if (fd >= 0)
                ::close(fd);
            throw std::system_error(error, std::generic_category(), "lock " + root.string());
        }
        try {
            check_publication(root);
        } catch (...) {
            ::close(fd);
            throw;
        }
    }
    Lock(const Lock&) = delete;
    Lock& operator=(const Lock&) = delete;
    ~Lock() { ::close(fd); }
};

constexpr auto marker = ".vgi-kdb-version";
int64_t read_version(const fs::path& path) {
    if (!fs::exists(path))
        return 1;
    auto file = File(path);
    require(file.size() == 8, "invalid kdb catalog version");
    auto version = load<int64_t>(bytes(file.whole()));
    require(version > 0 && version < INT64_MAX, "invalid kdb catalog version");
    return version;
}
void write_version(const fs::path& path, int64_t version) {
    std::ofstream out;
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out.open(path, std::ios::binary);
    out.write(reinterpret_cast<const char*>(&version), sizeof(version));
    out.close();
}

void validate_table_name(const std::string& name) {
    check_name(name);
    require(name.front() != '.' && name != "sym" && name != "par.txt",
            "reserved kdb table name: " + name);
}

// Publish the symbol domains before any columns referring to them. Keep the
// previous versions in the staging area until every exchange has succeeded.
void publish(const fs::path& root, const fs::path& stage, int64_t version, bool versioned = true) {
    struct Change {
        fs::path src, dst;
        bool replace;
    };
    std::vector<Change> changes;
    auto add = [&](const fs::path& src) {
        auto dst = root / src.lexically_relative(stage);
        if (src.parent_path() != stage &&
            !src.parent_path().filename().string().starts_with(".vgi-kdb-schema-"))
            dst = partition_path(root, src.parent_path().filename().string(), src.filename());
        require(!fs::is_symlink(src) && !fs::is_symlink(dst) && !fs::is_symlink(dst.parent_path()),
                "cannot publish kdb data over symlinks");
        bool replace = fs::exists(dst);
        if (replace)
            require(fs::is_directory(src)
                        ? fs::is_directory(dst) && (fs::is_regular_file(dst / ".d") || fs::is_empty(dst))
                        : fs::is_regular_file(dst),
                    "incompatible kdb destination: " + dst.string());
        changes.push_back({src, dst, replace});
    };
    for (const auto& entry : fs::directory_iterator(stage))
        if (entry.is_regular_file())
            add(entry.path());
    for (const auto& entry : fs::directory_iterator(stage)) {
        if (!entry.is_directory())
            continue;
        if (fs::exists(entry.path() / ".d")) {
            add(entry.path());
        } else {
            for (const auto& table : fs::directory_iterator(entry))
                add(table.path());
        }
    }
    if (versioned) {
        write_version(stage / marker, version + 1);
        add(stage / marker);
    }
    std::vector<fs::path> transfers;
    auto cleanup = [&]() {
        for (auto& dir : transfers) {
            std::error_code ec;
            fs::remove_all(dir, ec);
        }
    };
    std::vector<fs::path> created;
    // If undo itself fails, keep the exchanged originals for recovery. A
    // subsequent rollback RPC must never discard those backups.
    auto publishing = stage.parent_path() / "publishing";
    write_version(publishing, version);
    size_t done = 0;
    try {
        // A segment may be on another volume. Prepare a complete sibling on
        // that volume before the first exchange. Every rename (including undo)
        // is then local to a filesystem.
        for (auto& change : changes) {
            auto parent = change.dst.parent_path();
            if (fs::create_directory(parent))
                created.push_back(parent);
            if (parent == root)
                continue;
            auto pattern = (parent / ".vgi-kdb-publish-XXXXXX").string();
            if (!mkdtemp(pattern.data()))
                throw std::system_error(errno, std::generic_category(), "stage kdb segment");
            transfers.emplace_back(pattern);
            auto local = transfers.back() / "table";
            std::error_code ec;
            fs::rename(change.src, local, ec);
            if (ec == std::errc::cross_device_link)
                fs::copy(change.src, local, fs::copy_options::recursive);
            else if (ec)
                throw fs::filesystem_error("stage partition", change.src, local, ec);
            change.src = local;
        }
        for (const auto& change : changes) {
            publish_path(change.src, change.dst, change.replace);
            ++done;
        }
    } catch (...) {
        while (done) {
            auto& change = changes[--done];
            publish_path(change.dst, change.src, change.replace);
        }
        cleanup();
        for (auto& dir : created)
            fs::remove(dir);
        fs::remove(publishing);
        throw;
    }
    cleanup();
}
} // namespace

void publish_standalone(const fs::path& root, const fs::path& stage) {
    check_publication(root);
    compress_staged(stage);
    publish(root, stage / "data", read_version(root / marker), fs::exists(root / marker));
}

Database::Database(fs::path root, const TransactionId& id) : root_(fs::canonical(root)) {
    check_path(root_);
    if (!id || id->empty())
        return;
    require(id->size() <= 100, "invalid transaction identifier");
    constexpr char digits[] = "0123456789abcdef";
    std::string dir = ".vgi-kdb-tx-";
    for (unsigned char c : *id) {
        dir += digits[c >> 4];
        dir += digits[c & 15];
    }
    stage_ = root_ / dir;
    require(!fs::is_symlink(stage_), "invalid kdb transaction directory");
}

int64_t Database::version() const {
    Lock lock(root_, LOCK_SH);
    return read_version(root_ / marker);
}

void Database::prepare() {
    require(!stage_.empty(), "kdb write requires a VGI transaction");

    auto current = read_version(root_ / marker);
    if (fs::create_directory(stage_)) {
        fs::permissions(stage_, fs::perms::owner_all);
        write_version(stage_ / "base", current);
        fs::create_directory(stage_ / "data");
    }
    require(fs::is_regular_file(stage_ / "base") && read_version(stage_ / "base") == current,
            "conflicting kdb write, retry transaction");
}

std::set<std::string> Database::tables() const {
    Lock lock(root_, LOCK_SH);
    auto names = discover(root_);
    if (!stage_.empty() && fs::is_directory(stage_ / "data"))
        names.merge(discover(stage_ / "data"));
    return names;
}

Location Database::resolve(const std::string& name) const {
    check_name(name);
    auto data = stage_ / "data";
    if (stage_.empty() || !fs::is_directory(data) || !discover(data).contains(name))
        return locate(root_, name);
    auto staged = locate(data, name);
    staged.root = root_;
    staged.domain_overlay = data;
    if (staged.partition.empty() || !discover(root_).contains(name))
        return staged;
    auto full = locate(root_, name);
    if (full.parts.front().path.parent_path().filename() == schema_directory(full.partition)) {
        staged.partition = full.partition;
        return staged;
    }
    full.domain_overlay = data;
    for (auto& part : staged.parts) {
        auto it = std::lower_bound(full.parts.begin(), full.parts.end(), part.value,
                                   [](const auto& a, int64_t value) { return a.value < value; });
        if (it != full.parts.end() && it->value == part.value)
            *it = part;
        else
            full.parts.insert(it, part);
    }
    return full;
}
TableBounds Database::bounds(const std::string& name, bool use_sort_order) const {
    // Hold the publication lock through all endpoint reads, including the
    // transaction's overlay, so one response cannot mix committed versions.
    Lock lock(root_, LOCK_SH);
    return column_bounds(resolve(name), use_sort_order);
}

Location Database::lookup(const std::string& name) const {
    Lock lock(root_, LOCK_SH);
    auto loc = resolve(name);
    loc.catalog_version = read_version(root_ / marker);
    return loc;
}

bool Database::create(const std::string& name, const Schema& schema, bool if_absent,
                      const WriteOptions& defaults) {
    validate_table_name(name);
    Lock lock(root_);
    if (discover(root_).contains(name) || (!stage_.empty() && fs::is_directory(stage_ / "data") &&
                                           discover(stage_ / "data").contains(name))) {
        require(if_absent, "kdb table already exists: " + name);
        return false;
    }
    require(!fs::is_symlink(root_ / name) &&
                (!fs::exists(root_ / name) ||
                 (fs::is_directory(root_ / name) && fs::is_empty(root_ / name))),
            "kdb destination already exists");
    prepare();
    require(!fs::exists(stage_ / "incomplete"), "cannot continue a failed kdb transaction");
    write_version(stage_ / "incomplete", 1);
    auto options = defaults;
    options.catalog = true;
    std::erase_if(options.native, [&](const auto& kv) { return schema->GetFieldIndex(kv.first) < 0; });
    std::erase_if(options.symbols, [&](const auto& col) { return schema->GetFieldIndex(col) < 0; });
    auto data = stage_ / "data";
    bool shared = std::any_of(options.symbols.begin(), options.symbols.end(), [&](auto& name) {
        return schema->GetFieldByName(name)->type()->id() == arrow::Type::STRING;
    });
    if (shared && fs::exists(root_ / "sym"))
        symbols(root_ / "sym");
    if (shared && !fs::exists(root_ / "sym") && !fs::exists(data / "sym")) {
        std::ofstream out(data / "sym", std::ios::binary);
        out.exceptions(std::ios::failbit | std::ios::badbit);
        out.write("\xff\x01\x0b\0\0\0\0\0", 8);
        out.close();
    }
    auto fields = schema;
    auto target = data / name;
    if (!options.partition.empty() && schema->GetFieldIndex(options.partition) >= 0) {
        auto key = options.partition;
        require(schema->GetFieldIndex(key) == 0 && schema->num_fields() > 1,
                "the partition key must come first and have at least one physical column");
        require(schema->field(0)->type()->Equals(Location{root_, key, {}}.key(0)->type),
                "wrong type for kdb partition column: " + key);
        validate_partition_key(root_, key);
        validate_partition_key(data, key);
        target = data / schema_directory(key) / name;
        fs::create_directories(target.parent_path());
        options.partition_field = schema->field(0);
        fields = get(schema->RemoveField(0));
    }
    options.partition.clear();
    if (auto it = options.order_by.find(name); it != options.order_by.end()) {
        options.copy_order = it->second;
        for (auto& col : it->second) {
            auto field = fields->GetFieldByName(col);
            require(field && field->type()->id() != arrow::Type::LIST &&
                        (field->type()->id() != arrow::Type::STRING || options.symbols.contains(col)),
                    "invalid kdb sort key column: " + col);
        }
    }
    Writer writer(target, fields, options);
    writer.finish();
    fs::remove(stage_ / "incomplete");
    return true;
}

void Database::insert(const std::string& name, const arrow::RecordBatch& batch, const SortKey& order) {
    validate_table_name(name);
    Lock lock(root_);
    prepare();
    auto location = resolve(name);
    require(!fs::exists(stage_ / "incomplete"), "cannot continue a failed kdb transaction");
    write_version(stage_ / "incomplete", 1);
    append_rows(location, stage_ / "data", batch, order);
    fs::remove(stage_ / "incomplete");
}

void Database::finish(bool commit) {
    if (stage_.empty())
        return;
    Lock lock(root_);
    if (!fs::exists(stage_))
        return;
    auto recovery = "kdb publication interrupted, preserve backups in " + stage_.string();
    require(!fs::exists(stage_ / "publishing"), recovery);
    try {
        if (commit) {
            prepare();
            require(!fs::exists(stage_ / "incomplete"), "cannot commit a failed kdb transaction");
            compress_staged(stage_);
            publish(root_, stage_ / "data", read_version(root_ / marker));
        }
    } catch (...) {
        require(!fs::exists(stage_ / "publishing"), recovery);
        fs::remove_all(stage_);
        throw;
    }
    std::error_code ec;
    fs::remove_all(stage_, ec);
}
} // namespace kdb
