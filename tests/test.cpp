#include "catalog.h"
#include "objects.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>
#include <fstream>
#include <limits>
#include <unistd.h>

using namespace kdb;
using namespace std::string_literals;
using Catch::Matchers::ContainsSubstring;

namespace {
struct Sandbox {
    fs::path root;
    Sandbox() {
        auto path = (fs::temp_directory_path() / "vgi-kdb-files-test-XXXXXX").string();
        if (!mkdtemp(path.data()))
            throw std::runtime_error("mkdtemp failed");
        root = path;
    }
    ~Sandbox() {
        std::error_code ec;
        fs::remove_all(root, ec);
    }
    fs::path save(const fs::path& name, Bytes contents) {
        auto p = root / name;
        fs::create_directories(p.parent_path());
        std::ofstream file(p, std::ios::binary);
        file.exceptions(std::ios::badbit | std::ios::failbit);
        file << contents;
        file.close();
        return p;
    }
};

template <class T> std::string le(T v) {
    return {reinterpret_cast<char*>(&v), sizeof(v)};
}

std::string symbol_file(const std::string& name) {
    return "\xff\x01\x0b\0"s + le(0) + name + '\0';
}

std::string vector_header(uint8_t type, uint8_t attr = 0, uint64_t count = 0) {
    return "\xfe\x20"s + char(type) + char(attr) + le(0) + le(count);
}

Batch integers(int64_t n, int64_t last = 9) {
    arrow::Int64Builder values;
    for (int64_t i = 0; i < n; ++i)
        check(values.Append(i == n - 1 ? last : i % 5));
    auto array = get(values.Finish());
    return arrow::RecordBatch::Make(arrow::schema({arrow::field("x", arrow::int64())}), n, {array});
}

std::string compressed(uint32_t method, std::string block, uint64_t plain) {
    return "kxzipped"s + block + le(2) + le(method) + le(plain) + le(uint64_t(block.size() + 8)) +
           le(uint64_t(4096)) + le(uint32_t(block.size())) + le(method) + le(uint64_t(1));
}
} // namespace

TEST_CASE_METHOD(Sandbox, "mapped ranges survive window eviction and file close") {
    constexpr size_t window = 65536;
    auto contents = std::string(window, 'a') + std::string(window, 'b') + "tail";
    auto path = save("column", contents);
    Buffer first, crossing, last;
    {
        File file(path);
        first = file.read(window - 4, 4);
        crossing = file.read(window - 2, 4);
        REQUIRE(bytes(file.read(window, 4)) == "bbbb");
        last = file.read(2 * window, 4);
        REQUIRE(bytes(file.read(0, contents.size())) == contents);
        REQUIRE(file.read(contents.size(), 0)->size() == 0);
        REQUIRE_THROWS(file.read(contents.size(), 1));
        REQUIRE_THROWS(file.read(UINT64_MAX, 2));
    }
    REQUIRE(bytes(first) == "aaaa");
    REQUIRE(bytes(crossing) == "aabb");
    REQUIRE(bytes(last) == "tail");
    REQUIRE(File(save("empty", "")).whole()->size() == 0);
}

TEST_CASE_METHOD(Sandbox, "all block codecs round-trip over boundaries and a partial tail") {
    auto input = integers(26001);
    for (auto codec : {"none", "q", "gzip", "snappy", "lz4", "zstd"}) {
        CAPTURE(codec);
        auto target = root / codec;
        WriteOptions opts;
        opts.compression = codec;
        {
            Writer writer(target, input->schema(), opts);
            writer.write(*input);
            REQUIRE_FALSE(fs::exists(target));
            writer.finish();
        }
        File file(target / "x");
        REQUIRE(file.size() == 16 + 26001 * 8);
        if (opts.compression != "none")
            REQUIRE(fs::file_size(target / "x") < file.size());
        auto cross = file.read(65528, 24);
        REQUIRE(load<int64_t>(bytes(cross)) == 8189 % 5);
        REQUIRE(load<int64_t>(bytes(file.read(file.size() - 8, 8))) == 9);
        REQUIRE(load<int64_t>(bytes(cross), 16) == 8191 % 5);
        auto loc = locate(target);
        REQUIRE(estimate_rows(loc) == 26001);
        Reader reader(loc, describe(loc));
        int64_t offset = 0;
        for (int n : {8192, 8192, 8192, 1425}) {
            auto batch = reader.next();
            REQUIRE(batch);
            REQUIRE(batch->Equals(*input->Slice(offset, n)));
            offset += n;
        }
        REQUIRE_FALSE(reader.next());
    }
}

TEST_CASE_METHOD(Sandbox, "q IPC decodes overlapping references and rejects invalid ones") {
    // Literals 'a', 'b', then a six-byte back reference keyed by a XOR b.
    auto block = "\x01\0\x01\0"s + le(17) + le(16) +
                 "\x04"
                 "ab\x03\x04"s;
    auto file = save("ipc", compressed(1, block, 8));
    REQUIRE(File(file).whole()->ToString() == "abababab");
    block[15] = 7;
    save("ipc", compressed(1, block, 8));
    REQUIRE_THROWS_WITH(File(file).whole(), ContainsSubstring("compressed block"));
    for (auto data : {compressed(16, block, 8), compressed(1, block, 4097), compressed(1, "", 1),
                      "kxzipped"s + std::string(60, char(0xff))}) {
        save("ipc", data);
        REQUIRE_THROWS(File(file).whole());
    }
}

TEST_CASE_METHOD(Sandbox, "row estimates use the first physical vector without loading list data") {
    save("2025.01.01/t/.d", symbol_file("date") + "x\0"s);
    save("2025.01.01/t/x", vector_header(Long));
    auto t = locate(root, "t");
    REQUIRE(estimate_rows(t) == 0);
    // A typed list's offsets suffice, even without access to its side file.
    save("2025.01.01/t/x", vector_header(AnyMap + Int) + le(int64_t(2)) + le(int64_t(5)));
    REQUIRE(estimate_rows(t) == 2);
    save("2025.01.02/t/.d", symbol_file("x"));
    save("2025.01.02/t/x", "\xff\x01"s);
    REQUIRE_FALSE(estimate_rows(locate(root, "t")));
    REQUIRE_FALSE(estimate_rows(locate(save("flat", "\xff\x01"s))));
}

TEST_CASE_METHOD(Sandbox, "planner bounds use the full set of sorted segments") {
    save("par.txt", "east/\nwest/\n");
    for (auto segment : {"east", "west"})
        save(fs::path(segment) / "2025.01.01/t/.d", symbol_file("id"));
    save("east/2025.01.01/t/id", vector_header(Long, 1) + le(INT64_MIN) + le(int64_t(17)));
    auto path = save("west/2025.01.01/t/id", vector_header(Long, 1) + le(int64_t(-5)));
    auto loc = locate(root, "t");
    auto ranges = column_bounds(loc, true);
    REQUIRE_FALSE(ranges.at("date").has_null);
    auto& ids = ranges.at("id");
    REQUIRE(ids.has_null);
    REQUIRE(get(ids.min->GetScalar(0))->ToString() == "-5");
    REQUIRE(get(ids.max->GetScalar(0))->ToString() == "17");
    REQUIRE_FALSE(column_bounds(loc, false).contains("id"));
    for (auto data : {vector_header(Long, 1), vector_header(Long, 1) + le(INT64_MIN),
                      vector_header(Long) + le(int64_t(200)), vector_header(Int, 1) + le(5),
                      vector_header(Long, 1) + le(int64_t(5)) + le(int64_t(-5)), "corrupt"s}) {
        save(path, data);
        REQUIRE_FALSE(column_bounds(loc, true).contains("id"));
    }
    loc.declared = arrow::schema({arrow::field("id", arrow::utf8())});
    REQUIRE(column_bounds(loc, true).empty());
}

TEST_CASE_METHOD(Sandbox, "indexed attributes use the header count and validate the index") {
    save("t/.d", symbol_file("id"));
    auto data = le(10) + le(20);
    auto t = locate(root / "t");
    for (unsigned attr : {2, 3, 4}) {
        CAPTURE(attr);
        std::string index(24, 0);
        if (attr == 3)
            index += le(int64_t(2));
        if (attr == 4)
            index += le(int64_t(2)) + le(int64_t(0)) + le(int64_t(1));
        save("t/id", vector_header(Int, attr, 2) + data + index);
        REQUIRE(estimate_rows(t) == 2);
        REQUIRE(column_bounds(t, true).empty());
        auto b = Reader(t, describe(t)).next();
        REQUIRE(b->num_rows() == 2);
        REQUIRE(get(b->column(0)->GetScalar(1))->ToString() == "20");
        save("t/id", vector_header(Int, attr, UINT64_MAX) + data + index);
        REQUIRE_THROWS(describe(t));
        if (attr != 2) {
            save("t/id", vector_header(Int, attr, 1) + data + index);
            REQUIRE_THROWS(describe(t));
        }
    }
}

TEST_CASE_METHOD(Sandbox, "partial columns, missing rows and unsafe names fail before scanning") {
    auto p = save("t/.d", symbol_file("x")).parent_path();
    for (auto bad : {"\xff\x20"s, vector_header(Int) + "abc", vector_header(3), "\xfd\x20"s,
                     vector_header(Long, 5), vector_header(Int, 3, 10)}) {
        save("t/x", bad);
        REQUIRE_THROWS(describe(locate(p)));
    }
    save("t/x", vector_header(Int) + le(7));
    save("t/y", vector_header(Int));
    for (auto names : {symbol_file("x") + "y\0"s, symbol_file("../x"), symbol_file("x") + "x\0"s,
                       symbol_file("x") + "extra", symbol_file("")}) {
        save("t/.d", names);
        REQUIRE_THROWS(describe(locate(p)));
    }
    save("t/.d", symbol_file("x"));
    fs::rename(p / "x", root / "outside");
    fs::create_symlink(root / "outside", p / "x");
    REQUIRE_THROWS(describe(locate(p)));
}

TEST_CASE_METHOD(Sandbox, "dates, years and large numeric keys are distinguished") {
    for (auto [dir, key, number] : std::vector<std::tuple<std::string, std::string, int64_t>>{
             {"1999.12.31", "date", 10956},
             {"2000.01", "month", 10957},
             {"2025", "year", 2025},
             {"9223372036854775807", "int", INT64_MAX}}) {
        save(fs::path(key) / dir / "t/.d", symbol_file("x"));
        auto loc = locate(root / key, "t");
        REQUIRE(loc.partition == key);
        REQUIRE(loc.parts.at(0).value == number);
    }
    save("bad/2023.02.29/t/.d", symbol_file("x"));
    REQUIRE_THROWS(locate(root / "bad", "t"));
    save("year/5/t/.d", symbol_file("x"));
    REQUIRE(locate(root / "year", "t").partition == "int");
}

TEST_CASE_METHOD(Sandbox, "serialized columns enforce structure, depth and complete values") {
    auto data = "\xff\x01\x06\0"s + le(2) + le(1) + le(2);
    REQUIRE(parse_serialized(arrow::Buffer::FromString(data)).count == 2);
    for (size_t len = 0; len < data.size(); ++len)
        REQUIRE_THROWS(parse_serialized(arrow::Buffer::FromString(data.substr(0, len))));
    REQUIRE_THROWS(parse_serialized(arrow::Buffer::FromString(data + '!')));
    std::string deep = "\xff\x01";
    for (int i = 0; i < 30; ++i)
        deep += "\0\0"s + le(1);
    deep += data.substr(2);
    REQUIRE_THROWS_WITH(parse_serialized(arrow::Buffer::FromString(deep)), ContainsSubstring("nested"));
    auto names = symbol_file("a") + "b\0"s;
    auto symbols = parse_serialized(arrow::Buffer::FromString(names));
    REQUIRE(symbols.names.size() == 2);
    REQUIRE(symbols.names[1] == "b");
}

TEST_CASE_METHOD(Sandbox, "a cyclic list reference terminates with a diagnostic") {
    auto path = save("items#", std::string(4096, 0) + "\xfb\0\x4d"s + std::string(5, 0) +
                                   le(int64_t(1)) + le(int64_t(0)));
    File arena(path);
    size_t budget = 65536;
    REQUIRE_THROWS_WITH(arena_object(arena, 0, budget), ContainsSubstring("recursive"));
    REQUIRE_THROWS(arena_object(arena, 9999, budget));
    budget = 2;
    REQUIRE_THROWS_WITH(arena_object(arena, 0, budget), ContainsSubstring("budget"));
}

TEST_CASE_METHOD(Sandbox, "append is atomic for already open scans and refuses unrelated files") {
    auto t = root / "table";
    auto input = integers(9000);
    {
        Writer writer(t, input->schema());
        writer.write(*input);
        writer.finish();
    }
    auto loc = locate(t);
    Reader old(loc, describe(loc));
    REQUIRE(old.next()->num_rows() == 8192);
    WriteOptions opts;
    opts.append = true;
    {
        Writer writer(t, input->schema(), opts);
        writer.write(*integers(1, 42));
        writer.finish();
    }
    REQUIRE(old.next()->num_rows() == 808);
    Reader updated(loc, describe(loc));
    REQUIRE(updated.next()->num_rows() == 8192);
    auto last = updated.next();
    REQUIRE(last->num_rows() == 809);
    REQUIRE(get(last->column(0)->GetScalar(808))->ToString() == "42");
    save("table/userfile", "keep");
    REQUIRE_THROWS(Writer(t, input->schema(), opts));
    REQUIRE(File(t / "userfile").whole()->ToString() == "keep");
}

TEST_CASE_METHOD(Sandbox, "an interrupted or rejected transaction leaves no directory") {
    auto t = root / "table";
    auto input = integers(300);
    {
        Writer incomplete(t, input->schema());
        incomplete.write(*input);
    }
    REQUIRE(fs::is_empty(root));
    {
        Writer failed(t, input->schema());
        failed.write(*input);
        REQUIRE_THROWS(failed.write(*integers(1, INT64_MIN)));
        REQUIRE_THROWS(failed.finish());
    }
    REQUIRE(fs::is_empty(root));
}

TEST_CASE_METHOD(Sandbox, "append maintains the count in a classic vector header") {
    save("old/.d", symbol_file("x"));
    save("old/x", vector_header(Long, 0, 1) + le(int64_t(8)));
    auto input = integers(1, 17);
    WriteOptions opts;
    opts.append = true;
    Writer writer(root / "old", input->schema(), opts);
    writer.write(*input);
    writer.finish();
    REQUIRE(File(root / "old/x").whole()->ToString() ==
            vector_header(Long, 0, 2) + le(int64_t(8)) + le(int64_t(17)));
}

TEST_CASE_METHOD(Sandbox, "partition exports retain month, year and 64-bit integer keys") {
    for (const std::string key : {"month", "year", "int"}) {
        CAPTURE(key);
        auto val = key == "int" ? INT64_C(9000000000) : key == "year" ? INT64_C(2025) : INT64_C(10957);
        Location layout{root, key, {}};
        auto part = get(arrow::MakeArrayFromScalar(*layout.key(val), 3));
        auto data = integers(3);
        auto schema = arrow::schema({arrow::field(key, part->type()), data->schema()->field(0)});
        auto batch = arrow::RecordBatch::Make(schema, 3, {part, data->column(0)});
        WriteOptions opts;
        opts.table = "t";
        opts.partition = key;
        Writer writer(root / key, schema, opts);
        writer.write(*batch);
        writer.finish();
        auto loc = locate(root / key, "t");
        REQUIRE(loc.partition == key);
        REQUIRE(loc.parts.front().value == val);
        REQUIRE(Reader(loc, describe(loc)).next()->Equals(*batch));
    }
}

TEST_CASE_METHOD(Sandbox, "VGI transactions isolate table creation and reject stale commits") {
    auto batch = integers(3);
    Database a(root, "one"), b(root, "two");
    REQUIRE(a.create("t", batch->schema(), false));
    a.insert("t", *batch);
    REQUIRE(b.tables().empty());
    REQUIRE(a.tables().contains("t"));
    REQUIRE(b.create("t", batch->schema(), false));
    b.insert("t", *integers(1, 13));
    b.finish(true);
    REQUIRE_THROWS_WITH(a.finish(true), ContainsSubstring("conflicting"));
    auto published = locate(root, "t");
    REQUIRE(Reader(published, describe(published)).next()->Equals(*integers(1, 13)));
    auto old = File(root / "t/x").whole()->ToString();
    Database c(root, "three");
    c.insert("t", *batch);
    REQUIRE_THROWS(c.insert("t", *integers(1, INT64_MIN)));
    REQUIRE_THROWS_WITH(c.finish(true), ContainsSubstring("failed"));
    REQUIRE(File(root / "t/x").whole()->ToString() == old);
    REQUIRE(std::distance(fs::directory_iterator(root), fs::directory_iterator{}) == 2);
}

TEST_CASE_METHOD(Sandbox,
                 "an interrupted publication blocks a different attachment and preserves backups") {
    save("t/.d", symbol_file("x"));
    save("t/x", vector_header(Long, 0, 1) + le(int64_t(5)));
    Database tx(root, "other");
    for (const auto& name : {".vgi-kdb-tx-706964", ".vgi-kdb-a1B2c3"}) {
        auto stage = root / name;
        auto backup = save(stage / "data/t/x", "original");
        REQUIRE(tx.tables().contains("t"));
        save(stage / "publishing", le(int64_t(1)));
        REQUIRE_THROWS_WITH(tx.version(), ContainsSubstring("interrupted kdb publication"));
        REQUIRE_THROWS(tx.tables());
        REQUIRE_THROWS(tx.lookup("t"));
        REQUIRE_THROWS(tx.insert("t", *integers(1)));
        REQUIRE(File(backup).whole()->ToString() == "original");
        REQUIRE(fs::exists(stage / "publishing"));
        fs::remove_all(stage);
        REQUIRE(tx.version() == 1);
    }
}

TEST_CASE_METHOD(Sandbox, "catalog inserts preserve sorted tails and remove stale indexes") {
    save("t/.d", symbol_file("x"));
    save("t/x", vector_header(Long, 1, 1) + le(int64_t(5)));
    Database ordered(root, "ascending");
    ordered.insert("t", *integers(1, 9));
    ordered.finish(true);
    REQUIRE(File(root / "t/x").whole()->ToString() ==
            vector_header(Long, 1, 2) + le(int64_t(5)) + le(int64_t(9)));
    Database unordered(root, "descending");
    unordered.insert("t", *integers(1, 2));
    unordered.finish(true);
    REQUIRE(File(root / "t/x").read(0, 16)->ToString() == vector_header(Long, 0, 3));
    save("t/x", vector_header(Long, 3, 1) + le(int64_t(10)) + le(int64_t(1)));
    Database indexed(root, "parted");
    indexed.insert("t", *integers(1, 11));
    indexed.finish(true);
    REQUIRE(File(root / "t/x").whole()->ToString() ==
            vector_header(Long, 0, 2) + le(int64_t(10)) + le(int64_t(11)));
}

TEST_CASE_METHOD(Sandbox, "catalog refuses to replace unrelated files or symlinks") {
    auto input = integers(1);
    save("app.q", "value");
    Database tx(root, "writer");
    REQUIRE_THROWS(tx.create("app.q", input->schema(), false));
    REQUIRE_THROWS(tx.create("../t", input->schema(), false));
    save("t/.d", symbol_file("x"));
    save("t/x", vector_header(Long));
    fs::create_symlink(root / "app.q", root / "t/unknown");
    REQUIRE_THROWS(tx.insert("t", *input));
    tx.finish(false);
    REQUIRE(File(root / "app.q").whole()->ToString() == "value");
    REQUIRE(fs::is_symlink(root / "t/unknown"));
}

TEST_CASE_METHOD(Sandbox, "sorted range selection bisects and skips batches") {
    save("t/.d", symbol_file("x"));
    std::string data = vector_header(Long, 1);
    for (int64_t i = 0; i < 32768; ++i)
        data += le(i);
    save("t/x", data);
    auto loc = locate(root, "t");
    RangeFilters filters;
    filters["x"] = [](const auto& lo, const auto& hi) {
        return static_cast<const arrow::Int64Scalar&>(lo).value <= 9000 &&
               static_cast<const arrow::Int64Scalar&>(hi).value >= 9000;
    };
    Reader scan(loc, describe(loc), {}, filters);
    auto batch = scan.next();
    REQUIRE(batch->num_rows() == 8192);
    REQUIRE(get(batch->column(0)->GetScalar(0))->ToString() == "8192");
    REQUIRE_FALSE(scan.next());
}

TEST_CASE_METHOD(Sandbox, "failed publication retains unrelated files") {
    auto input = integers(2);
    Database tx(root, "publish");
    tx.create("t", input->schema(), false);
    tx.insert("t", *input);
    // Simulate a conflicting destination before the first exchange.
    save("t", "external");
    REQUIRE_THROWS(tx.finish(true));
    REQUIRE(File(root / "t").whole()->ToString() == "external");
    REQUIRE_FALSE(fs::exists(root / ".vgi-kdb-version"));
}

TEST_CASE_METHOD(Sandbox, "ordered inserts enforce the previous batch boundary") {
    Database tx(root, "key");
    auto input = integers(2);
    tx.create("t", input->schema(), false);
    tx.insert("t", *input, {"x"});
    REQUIRE_THROWS_WITH(tx.insert("t", *integers(1, 7), {"x"}), ContainsSubstring("sort order"));
    tx.finish(false);
    REQUIRE(fs::is_empty(root));
}

TEST_CASE_METHOD(Sandbox, "the leading column sets the readable length but writes require agreement") {
    save("t/.d", symbol_file("x") + "y\0"s);
    auto x = vector_header(Long) + le(int64_t(1));
    save("t/x", x);
    save("t/y", vector_header(Int) + le(2) + le(3));
    auto loc = locate(root / "t");
    auto schema = describe(loc);
    auto batch = Reader(loc, schema).next();
    REQUIRE(batch->num_rows() == 1);
    REQUIRE(get(batch->column(1)->GetScalar(0))->ToString() == "2");
    REQUIRE_THROWS_WITH(describe(loc, true), ContainsSubstring("column length"));
    Database db(root, "test");
    REQUIRE_THROWS_WITH(db.insert("t", *batch), ContainsSubstring("column length"));
    db.finish(false);
    REQUIRE(File(root / "t/x").whole()->ToString() == x);
}

TEST_CASE_METHOD(Sandbox, "schema declarations project, reorder and safely convert columns") {
    save("t/.d", symbol_file("x") + "y\0z\0"s);
    save("t/x", vector_header(Int) + le(1000));
    save("t/y", vector_header(Short) + le(int16_t(2)));
    auto table = locate(root / "t");
    table.declared = declare_columns("y BIGINT, x:double");
    auto schema = describe(table);
    REQUIRE(schema->num_fields() == 2);
    REQUIRE(schema->field(0)->type()->Equals(arrow::int64()));
    auto data = Reader(table, schema).next();
    REQUIRE(get(data->column(0)->GetScalar(0))->ToString() == "2");
    REQUIRE(get(data->column(1)->GetScalar(0))->ToString() == "1000");
    table.declared = declare_columns("x tinyint");
    REQUIRE_THROWS(Reader(table, describe(table)).next());
    REQUIRE_THROWS(declare_columns("x int,x"));
    REQUIRE_THROWS(declare_columns("x unknown"));
}

TEST_CASE_METHOD(Sandbox, "domains grow across partitions, and existing IDs keep their meaning") {
    auto file = save("sym", symbol_file("A"));
    Domains domains;
    auto& names = domain_names(domains, file);
    arrow::StringBuilder out;
    append_enum(out, le(0), 4, names, file);
    save("sym", symbol_file("A") + "B\0"s);
    append_enum(out, le(int64_t(1)), 8, names, file);
    auto data = get(out.Finish());
    REQUIRE(data->length() == 2);
    REQUIRE(get(data->GetScalar(1))->ToString() == "B");
    save("sym", symbol_file("C") + "B\0D\0"s);
    REQUIRE_THROWS_WITH(append_enum(out, le(2), 4, names, file), ContainsSubstring("domain changed"));
}

TEST_CASE_METHOD(Sandbox, "native ordered export sorts batches and rejects a descending boundary") {
    auto rows = integers(4, -1);
    WriteOptions opts;
    opts.copy_order = {"x"};
    {
        Writer writer(root / "ordered", rows->schema(), opts);
        writer.write(*rows);
        writer.write(*integers(1, 9));
        writer.finish();
    }
    auto data = File(root / "ordered/x").whole()->ToString();
    REQUIRE(data == vector_header(Long, 1) + le(int64_t(-1)) + le(int64_t(0)) + le(int64_t(1)) +
                        le(int64_t(2)) + le(int64_t(9)));
    {
        Writer writer(root / "bad", rows->schema(), opts);
        writer.write(*rows);
        REQUIRE_THROWS_WITH(writer.write(*integers(1, 0)), ContainsSubstring("sort order"));
        REQUIRE_THROWS(writer.finish());
    }
    REQUIRE_FALSE(fs::exists(root / "bad"));
}

TEST_CASE_METHOD(Sandbox, "read limits account for batches and data bytes") {
    auto rows = integers(4);
    {
        Writer writer(root / "t", rows->schema());
        writer.write(*rows);
        writer.finish();
    }
    auto table = locate(root / "t");
    ReadOptions opts;
    opts.block_rows = 2;
    opts.max_rows = 3;
    Reader reader(table, rows->schema(), {}, {}, opts);
    REQUIRE(reader.next()->num_rows() == 2);
    REQUIRE_THROWS_WITH(reader.next(), ContainsSubstring("max_rows_to_read"));
    opts.max_bytes = 15;
    REQUIRE_THROWS_WITH(Reader(table, rows->schema(), {}, {}, opts).next(),
                        ContainsSubstring("max_bytes_to_read"));
}
