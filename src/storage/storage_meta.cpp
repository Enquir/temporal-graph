#include "storage/storage_meta.h"

#include <fstream>
#include <stdexcept>

namespace {

constexpr uint32_t kMetaMagic = 0x4D455441; // "META"
constexpr int32_t kMetaVersion = 1;

} // namespace

void StorageMeta::save(const std::string& path) const {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("Failed to write: " + path);
    }

    uint32_t magic = kMetaMagic;
    int32_t version_to_write = kMetaVersion;
    out.write(reinterpret_cast<const char*>(&magic), sizeof(uint32_t));
    out.write(reinterpret_cast<const char*>(&version_to_write), sizeof(int32_t));

    out.write(reinterpret_cast<const char*>(&edges_per_chunk), sizeof(int32_t));
    out.write(reinterpret_cast<const char*>(&num_vertices), sizeof(int32_t));
    out.write(reinterpret_cast<const char*>(&num_edges), sizeof(int64_t));
    out.write(reinterpret_cast<const char*>(&min_timestamp), sizeof(int64_t));
    out.write(reinterpret_cast<const char*>(&max_timestamp), sizeof(int64_t));
    out.write(reinterpret_cast<const char*>(&total_windows), sizeof(int32_t));
    out.write(reinterpret_cast<const char*>(&total_chunks), sizeof(int32_t));
}

void StorageMeta::load(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("Failed to read: " + path);
    }

    uint32_t magic = 0;
    int32_t version_read = 0;
    in.read(reinterpret_cast<char*>(&magic), sizeof(uint32_t));
    in.read(reinterpret_cast<char*>(&version_read), sizeof(int32_t));
    if (magic != kMetaMagic || version_read != kMetaVersion) {
        throw std::runtime_error("Storage meta version mismatch: " + path);
    }

    in.read(reinterpret_cast<char*>(&edges_per_chunk), sizeof(int32_t));
    in.read(reinterpret_cast<char*>(&num_vertices), sizeof(int32_t));
    in.read(reinterpret_cast<char*>(&num_edges), sizeof(int64_t));
    in.read(reinterpret_cast<char*>(&min_timestamp), sizeof(int64_t));
    in.read(reinterpret_cast<char*>(&max_timestamp), sizeof(int64_t));
    in.read(reinterpret_cast<char*>(&total_windows), sizeof(int32_t));
    in.read(reinterpret_cast<char*>(&total_chunks), sizeof(int32_t));
}
