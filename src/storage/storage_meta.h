#pragma once

#include <cstdint>
#include <string>

struct StorageMeta {
    int32_t version = 1;
    int32_t edges_per_chunk = 0;
    int32_t num_vertices = 0;
    int64_t num_edges = 0;
    int64_t min_timestamp = 0;
    int64_t max_timestamp = 0;
    int32_t total_windows = 0;
    int32_t total_chunks = 0;

    void save(const std::string& path) const;
    void load(const std::string& path);
};
