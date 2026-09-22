#include "storage/memory_buffer_pool.h"

#include <algorithm>

MemoryBufferPool::MemoryBufferPool(BufferMode mode, int capacity, int segment_size)
    : mode_(mode), capacity_(capacity), segment_size_(segment_size) {
    if (segment_size_ <= 0) {
        segment_size_ = 16;
    }
}

bool MemoryBufferPool::append(const Edge& edge) {
    ++size_;

    if (mode_ == BufferMode::PURE_SKIPLIST) {
        insert_skiplist_(edge);
        return size_ >= capacity_;
    }

    auto& meta = ensure_vertex_meta_(edge.src);

    if (mode_ == BufferMode::HYBRID_MEMGRAPH && meta.count >= segment_size_) {
        insert_skiplist_(edge);
        return size_ >= capacity_;
    }

    if (meta.count < meta.capacity) {
        array_[meta.start + meta.count] = edge;
        ++meta.count;
        return size_ >= capacity_;
    }

    // PURE_ARRAY: grow the per-vertex contiguous segment and move data.
    int new_capacity = std::max(meta.capacity * 2, meta.capacity + 1);
    while (new_capacity < meta.count + 1) {
        new_capacity *= 2;
    }

    int new_start = static_cast<int>(array_.size());
    array_.resize(static_cast<std::size_t>(new_start + new_capacity));
    for (int i = 0; i < meta.count; ++i) {
        array_[new_start + i] = array_[meta.start + i];
    }

    meta.start = new_start;
    meta.capacity = new_capacity;
    array_[meta.start + meta.count] = edge;
    ++meta.count;

    return size_ >= capacity_;
}

std::vector<Edge> MemoryBufferPool::extract_all_and_clear() {
    std::vector<Edge> edges;
    edges.reserve(static_cast<std::size_t>(size_));

    if (mode_ == BufferMode::PURE_SKIPLIST) {
        for (const auto& entry : skiplist_) {
            edges.push_back(entry.second);
        }
    } else {
        for (const auto& entry : meta_) {
            const auto& meta = entry.second;
            for (int i = 0; i < meta.count; ++i) {
                edges.push_back(array_[meta.start + i]);
            }
        }
        if (mode_ == BufferMode::HYBRID_MEMGRAPH) {
            for (const auto& entry : skiplist_) {
                edges.push_back(entry.second);
            }
        }
    }

    array_.clear();
    meta_.clear();
    skiplist_.clear();
    size_ = 0;
    seq_ = 0;

    return edges;
}

int MemoryBufferPool::size() const {
    return size_;
}

void MemoryBufferPool::insert_skiplist_(const Edge& edge) {
    SkipKey key{edge.src, edge.timestamp, seq_++};
    skiplist_.emplace(key, edge);
}

MemoryBufferPool::VertexBufferMeta& MemoryBufferPool::ensure_vertex_meta_(int src) {
    auto it = meta_.find(src);
    if (it != meta_.end()) {
        return it->second;
    }

    VertexBufferMeta meta;
    meta.start = static_cast<int>(array_.size());
    meta.capacity = (mode_ == BufferMode::HYBRID_MEMGRAPH) ? segment_size_ : std::max(1, segment_size_);
    meta.count = 0;

    array_.resize(static_cast<std::size_t>(meta.start + meta.capacity));
    auto result = meta_.emplace(src, meta);
    return result.first->second;
}
