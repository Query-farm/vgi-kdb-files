#pragma once

#include <arrow/buffer.h>
#include <arrow/io/type_fwd.h>
#include <arrow/result.h>
#include <bit>
#include <cstring>
#include <filesystem>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace kdb {
namespace fs = std::filesystem;
using Bytes = std::string_view;
using Buffer = std::shared_ptr<arrow::Buffer>;
static_assert(std::endian::native == std::endian::little, "kdb files require a little-endian host");

inline void require(bool condition, const std::string& message) {
    if (!condition)
        throw std::runtime_error(message);
}

inline void check(const arrow::Status& status) {
    if (!status.ok())
        throw std::runtime_error(status.ToString());
}

template <class T> T get(arrow::Result<T> result) {
    check(result.status());
    return std::move(result).ValueUnsafe();
}

template <class T> T load(Bytes data, size_t offset = 0) {
    if (offset > data.size() || data.size() - offset < sizeof(T))
        throw std::runtime_error("truncated kdb value");
    T result;
    std::memcpy(&result, data.data() + offset, sizeof(result));
    return result;
}

inline Bytes bytes(const Buffer& b) {
    return {reinterpret_cast<const char*>(b->data()), static_cast<size_t>(b->size())};
}

// Worker-wide policies are configured once, before serving any requests.
void set_user_files_path(const fs::path& root);
fs::path user_path(const fs::path& path);
void check_path(const fs::path& path);
void check_name(Bytes name);
std::vector<std::string> symbols(const fs::path& path);

// Plain ranges are zero-copy slices of a mapping. Compressed ranges retain the
// decompressed block even if another read evicts it from the one-block cache.
class File {
public:
    explicit File(const fs::path& path);
    uint64_t size() const { return size_; }
    unsigned level() const { return level_; }
    unsigned codec() const { return codec_; }
    uint64_t block_size() const { return block_size_; }
    Buffer read(uint64_t offset, uint64_t length);
    Buffer whole();

private:
    struct Block {
        uint64_t start;
        uint32_t size;
        uint32_t codec;
    };
    Buffer block(size_t i);
    unsigned codec_ = 0, level_ = 0;
    std::string path_;
    std::shared_ptr<arrow::io::MemoryMappedFile> mapping_;
    Buffer cached_;
    std::vector<Block> blocks_;
    uint64_t size_ = 0, block_size_ = 0;
    size_t cached_index_ = SIZE_MAX;
};
} // namespace kdb
