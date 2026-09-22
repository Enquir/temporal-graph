#include "index/vertex_sparse_index.h"

#include <cstdint>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <cassert>

namespace {

constexpr uint32_t kVidxMagic = 0x56494458; // "VIDX"
constexpr int32_t kVidxVersion = 1;

} // namespace

VertexSparseIndex::VertexSparseIndex(int num_vertices) {
    sparse_index_.resize(num_vertices);
}

void VertexSparseIndex::append(int vertex, const VertexWindowRecord& record) {
    if (vertex < 0 || vertex >= static_cast<int>(sparse_index_.size())) return;
    // 保证追加顺序单调（调试用）
    auto& vec = sparse_index_[vertex];
    assert(vec.empty() || vec.back().window_id <= record.window_id);
    vec.push_back(record);
}

std::vector<VertexWindowRecord> VertexSparseIndex::query(
    int u,
    long long t_start,
    long long t_end,
    const TimeWindowDirectory& tw_dir) const {
    std::vector<VertexWindowRecord> result;
    if (u < 0 || u >= static_cast<int>(sparse_index_.size())) {
        return result;
    }

    auto windows = tw_dir.query_windows(t_start, t_end);
    if (windows.empty()) {
        return result;
    }

    const auto& records = sparse_index_[u];

    // Merge window list with sparse records to avoid scanning unrelated windows.
    std::size_t w = 0;
    for (const auto& record : records) {
        while (w < windows.size() && windows[w].window_id < record.window_id) {
            ++w;
        }
        if (w >= windows.size()) {
            break;
        }
        if (windows[w].window_id == record.window_id) {
            result.push_back(record);
        }
    }

    return result;
}

std::vector<VertexWindowRecord> VertexSparseIndex::query_after(
    int u,
    long long t_current,
    const TimeWindowDirectory& tw_dir) const {
    return query(u, t_current, std::numeric_limits<long long>::max(), tw_dir);
}

void VertexSparseIndex::save(const std::string& path) const {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("Failed to write: " + path);
    }

    uint32_t magic = kVidxMagic;
    int32_t version = kVidxVersion;
    out.write(reinterpret_cast<const char*>(&magic), sizeof(uint32_t));
    out.write(reinterpret_cast<const char*>(&version), sizeof(int32_t));

    int32_t num_vertices = static_cast<int32_t>(sparse_index_.size());
    out.write(reinterpret_cast<const char*>(&num_vertices), sizeof(int32_t));

    for (const auto& records : sparse_index_) {
        int32_t count = static_cast<int32_t>(records.size());
        out.write(reinterpret_cast<const char*>(&count), sizeof(int32_t));
        for (const auto& record : records) {
            int32_t window_id = record.window_id;
            int32_t chunk_id = record.chunk_id;
            int32_t offset = record.offset;
            int32_t edge_count = record.edge_count;
            out.write(reinterpret_cast<const char*>(&window_id), sizeof(int32_t));
            out.write(reinterpret_cast<const char*>(&chunk_id), sizeof(int32_t));
            out.write(reinterpret_cast<const char*>(&offset), sizeof(int32_t));
            out.write(reinterpret_cast<const char*>(&edge_count), sizeof(int32_t));
        }
    }
}

void VertexSparseIndex::load(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("Failed to read: " + path);
    }

    uint32_t magic = 0;
    int32_t version = 0;
    in.read(reinterpret_cast<char*>(&magic), sizeof(uint32_t));
    in.read(reinterpret_cast<char*>(&version), sizeof(int32_t));
    if (magic != kVidxMagic || version != kVidxVersion) {
        throw std::runtime_error("Vertex sparse index version mismatch: " + path);
    }

    int32_t num_vertices = 0;
    in.read(reinterpret_cast<char*>(&num_vertices), sizeof(int32_t));
    sparse_index_.assign(num_vertices, {});

    for (int32_t i = 0; i < num_vertices; ++i) {
        int32_t count = 0;
        in.read(reinterpret_cast<char*>(&count), sizeof(int32_t));
        auto& records = sparse_index_[i];
        records.reserve(count);
        for (int32_t j = 0; j < count; ++j) {
            VertexWindowRecord record{};
            int32_t window_id = 0;
            int32_t chunk_id = 0;
            int32_t offset = 0;
            int32_t edge_count = 0;
            in.read(reinterpret_cast<char*>(&window_id), sizeof(int32_t));
            in.read(reinterpret_cast<char*>(&chunk_id), sizeof(int32_t));
            in.read(reinterpret_cast<char*>(&offset), sizeof(int32_t));
            in.read(reinterpret_cast<char*>(&edge_count), sizeof(int32_t));
            record.window_id = window_id;
            record.chunk_id = chunk_id;
            record.offset = offset;
            record.edge_count = edge_count;
            records.push_back(record);
        }
    }
}

std::size_t VertexSparseIndex::size() const {
    return sparse_index_.size();
}

std::size_t VertexSparseIndex::total_records() const {
    std::size_t total = 0;
    for (const auto& records : sparse_index_) {
        total += records.size();
    }
    return total;
}

std::vector<int> VertexSparseIndex::active_vertices() const {
    std::vector<int> result;
    result.reserve(sparse_index_.size());
    for (size_t v = 0; v < sparse_index_.size(); ++v) {
        if (!sparse_index_[v].empty()) {
            result.push_back(static_cast<int>(v));
        }
    }
    return result;
}

const std::vector<VertexWindowRecord>& VertexSparseIndex::all_records(int u) const {
    static const std::vector<VertexWindowRecord> empty_records;
    if (u < 0 || u >= static_cast<int>(sparse_index_.size())) {
        return empty_records;
    }
    return sparse_index_[u];
}
