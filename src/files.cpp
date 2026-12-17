#include "files.h"
#include <array>
#include <arrow/io/file.h>
#include <arrow/util/utf8.h>
#include <lz4.h>
#include <snappy.h>
#include <zlib.h>
#include <zstd.h>

namespace kdb {
namespace {
fs::path user_files;
}
void set_user_files_path(const fs::path& root) {
    require(fs::is_directory(root), "user-files-path must be a directory");
    user_files = fs::canonical(root);
}

fs::path user_path(const fs::path& path) {
    require(!path.empty(), "empty kdb path");
    auto result = user_files / path;
    check_path(result);
    return result;
}
void check_path(const fs::path& path) {
    require(!path.empty() && path.string().find(char(0)) == std::string::npos, "invalid kdb path");
    if (!user_files.empty()) {
        auto resolved = fs::weakly_canonical(fs::absolute(path));
        auto relative = resolved.lexically_relative(user_files);
        require(!relative.empty() && *relative.begin() != "..",
                "outside --user-files-path: " + path.string());
    }
}

namespace {
// q IPC updates its XOR dictionary only for literal pairs and the first
// two bytes of a back-reference. References may overlap the output.
bool unpack_ipc(Bytes src, char* out, size_t n) {
    if (src.size() < 12 || src[0] != 1 || src[2] != 1 || load<uint32_t>(src, 4) != src.size() ||
        load<uint32_t>(src, 8) != n + 8)
        return false;
    std::array<size_t, 256> offsets;
    offsets.fill(SIZE_MAX);
    size_t pos = 0, next = 0, cursor = 12;
    while (pos < n) {
        if (cursor == src.size())
            return false;
        auto flags = static_cast<unsigned char>(src[cursor++]);
        for (unsigned bit = 1; bit < 256 && pos < n; bit <<= 1) {
            bool ref = (flags & bit) != 0;
            if (cursor == src.size())
                return false;
            unsigned char code = src[cursor++];
            size_t extra = 0;
            if (ref) {
                if (cursor == src.size())
                    return false;
                extra = static_cast<unsigned char>(src[cursor++]);
                size_t from = offsets[code];
                if (from >= pos || extra + 2 > n - pos)
                    return false;
                for (size_t i = 0; i < extra + 2; ++i)
                    out[pos + i] = out[from + i];
                pos += 2;
            } else {
                out[pos++] = static_cast<char>(code);
            }
            while (next + 1 < pos) {
                offsets[static_cast<unsigned char>(out[next] ^ out[next + 1])] = next;
                ++next;
            }
            if (ref)
                next = pos += extra;
        }
    }
    return true;
}

bool unpack(uint32_t codec, Bytes src, char* out, size_t n) {
    size_t length = 0;
    switch (codec) {
        case 1:
            return unpack_ipc(src, out, n);
        case 2: {
            uLongf actual = n;
            return uncompress(reinterpret_cast<Bytef*>(out), &actual,
                              reinterpret_cast<const Bytef*>(src.data()), src.size()) == Z_OK &&
                   actual == n;
        }
        case 3:
            return snappy::GetUncompressedLength(src.data(), src.size(), &length) && length == n &&
                   snappy::RawUncompress(src.data(), src.size(), out);
        case 4:
            return LZ4_decompress_safe(src.data(), out, src.size(), n) == static_cast<int>(n);
        case 5:
            return ZSTD_decompress(out, n, src.data(), src.size()) == n;
        default:
            return false;
    }
}
} // namespace

void check_name(Bytes name) {
    require(!name.empty() && name != "." && name != ".." && name.find_first_of("/\\") == Bytes::npos &&
                name.find('\0') == Bytes::npos && arrow::util::ValidateUTF8(name),
            "invalid kdb file name: " + std::string(name));
}

File::File(const fs::path& path) : path_(path.string()) {
    check_path(path);
    require(fs::is_regular_file(path) && !fs::is_symlink(path), "expected a regular kdb file: " + path_);
    mapping_ = get(arrow::io::MemoryMappedFile::Open(path_, arrow::io::FileMode::READ));
    size_ = get(mapping_->GetSize());
    // Arrow advises the OS to prefetch every range passed to ReadAt.
    // Opening a column for its header must not fault in the entire file.
    if (size_ < 8 || bytes(get(mapping_->ReadAt(0, 8))) != "kxzipped")
        return;

    auto bad = "invalid kxzipped directory: " + path_;
    require(size_ >= 48, bad);
    uint64_t count = load<uint64_t>(bytes(get(mapping_->ReadAt(size_ - 8, 8))));
    require(count <= (size_ - 48) / 8, bad);
    size_t tail = size_ - 40 - count * 8;
    auto directory = get(mapping_->ReadAt(tail, size_ - tail));
    Bytes meta = bytes(directory);
    codec_ = load<uint8_t>(meta, 4);
    level_ = load<uint8_t>(meta, 5);
    require(codec_ <= 5, "encrypted or unknown kdb codec: " + path_);
    size_ = load<uint64_t>(meta, 8);
    block_size_ = load<uint64_t>(meta, 24);
    require(block_size_ >= 4096 && block_size_ <= 1048576 && std::has_single_bit(block_size_) &&
                count == size_ / block_size_ + (size_ % block_size_ != 0) &&
                load<uint64_t>(meta, 16) == tail,
            bad);
    size_t offset = 8;
    for (size_t i = 0; i < count; ++i) {
        auto length = load<uint32_t>(meta, 32 + 8 * i);
        auto codec = load<uint32_t>(meta, 36 + 8 * i);
        require(codec <= 5 && length && length <= 2 * block_size_ && length <= tail - offset, bad);
        blocks_.push_back({offset, length, codec});
        offset += length;
    }
    require(offset == tail, bad);
}

Buffer File::block(size_t i) {
    if (i == cached_index_)
        return cached_;
    const auto& b = blocks_.at(i);
    size_t n = std::min(block_size_, size_ - i * block_size_);
    auto error = "invalid compressed block " + std::to_string(i) + " in " + path_;
    auto packed = get(mapping_->ReadAt(b.start, b.size));
    if (!b.codec) {
        require(n == b.size, error);
        cached_ = std::move(packed);
    } else {
        auto dst = get(arrow::AllocateBuffer(n));
        require(unpack(b.codec, bytes(packed), reinterpret_cast<char*>(dst->mutable_data()), n), error);
        cached_ = std::move(dst);
    }
    cached_index_ = i;
    return cached_;
}

Buffer File::read(uint64_t offset, uint64_t length) {
    require(offset <= size_ && length <= size_ - offset, "truncated kdb file: " + path_);
    if (!length)
        return arrow::Buffer::FromString("");
    if (!block_size_) {
        // Amortize small sequential reads of strings and list elements.
        constexpr uint64_t window = 65536;
        if (length > window - offset % window)
            return get(mapping_->ReadAt(offset, length));
        if (cached_index_ != offset / window) {
            auto start = offset - offset % window;
            cached_ = get(mapping_->ReadAt(start, std::min(window, size_ - start)));
            cached_index_ = offset / window;
        }
        return arrow::SliceBuffer(cached_, offset % window, length);
    }
    if (length <= block_size_ - offset % block_size_)
        return arrow::SliceBuffer(block(offset / block_size_), offset % block_size_, length);
    require(length <= (1ULL << 30), "compressed range exceeds 1 GiB: " + path_);
    auto dst = get(arrow::AllocateBuffer(length));
    for (size_t copied = 0; copied < length;) {
        auto b = block(offset / block_size_);
        auto part = bytes(b).substr(offset % block_size_, length - copied);
        std::memcpy(dst->mutable_data() + copied, part.data(), part.size());
        offset += part.size();
        copied += part.size();
    }
    return dst;
}

Buffer File::whole() {
    return read(0, size_);
}

std::vector<std::string> symbols(const fs::path& path) {
    auto buffer = File(path).whole();
    auto data = bytes(buffer);
    auto error = "malformed symbol list: " + path.string();
    require(data.size() >= 8 && data.starts_with("\xff\x01\x0b"), error);
    // q appends symbols without updating the count.
    std::vector<std::string> names;
    for (size_t pos = 8; pos < data.size();) {
        auto end = data.find('\0', pos);
        require(end != Bytes::npos && arrow::util::ValidateUTF8(data.substr(pos, end - pos)), error);
        names.emplace_back(data.substr(pos, end - pos));
        pos = end + 1;
    }
    return names;
}
} // namespace kdb
