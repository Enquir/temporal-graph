#pragma once

#include <unordered_map>
#include <vector>
#include <map>

#include "graph/temporal_graph.h"

enum class BufferMode {
    PURE_ARRAY,
    PURE_SKIPLIST,
    HYBRID_MEMGRAPH
};

class MemoryBufferPool {
public:
    MemoryBufferPool(BufferMode mode, int capacity, int segment_size = 16);

    bool append(const Edge& edge);
    std::vector<Edge> extract_all_and_clear();
    int size() const;

private:
    struct VertexBufferMeta {
        int start = 0;
        int count = 0;
        int capacity = 0;
    };

    struct SkipKey {
        int src = 0;
        long long ts = 0;
        long long seq = 0;
    };

    struct SkipKeyLess {
        bool operator()(const SkipKey& a, const SkipKey& b) const {
            if (a.src != b.src) {
                return a.src < b.src;
            }
            if (a.ts != b.ts) {
                return a.ts < b.ts;
            }
            return a.seq < b.seq;
        }
    };

    void insert_skiplist_(const Edge& edge);
    VertexBufferMeta& ensure_vertex_meta_(int src);

    BufferMode mode_;
    int capacity_;
    int segment_size_;
    int size_ = 0;
    long long seq_ = 0;

    std::vector<Edge> array_;
    std::unordered_map<int, VertexBufferMeta> meta_;
    std::multimap<SkipKey, Edge, SkipKeyLess> skiplist_;
};
