#pragma once

#include <string>
#include <vector>

#include "index/time_window_directory.h"

struct VertexWindowRecord {
    int window_id;
    int chunk_id;
    int offset;
    int edge_count;
};

class VertexSparseIndex {
public:
    VertexSparseIndex() = default;
    explicit VertexSparseIndex(int num_vertices);

    void append(int vertex, const VertexWindowRecord& record);

    std::vector<VertexWindowRecord> query(
        int u,
        long long t_start,
        long long t_end,
        const TimeWindowDirectory& tw_dir) const;

    std::vector<VertexWindowRecord> query_after(
        int u,
        long long t_current,
        const TimeWindowDirectory& tw_dir) const;

    void save(const std::string& path) const;
    void load(const std::string& path);

    std::size_t size() const;
    std::size_t total_records() const;

    // 返回所有至少有一条索引记录的节点 ID（即真实发生过出边的节点）
    std::vector<int> active_vertices() const;

    // 返回节点 u 的全部 VertexWindowRecord（跨所有它活跃过的 window）
    // 若 u 越界或从未活跃，返回空引用视图
    const std::vector<VertexWindowRecord>& all_records(int u) const;

private:
    std::vector<std::vector<VertexWindowRecord>> sparse_index_;
};
