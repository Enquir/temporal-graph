#pragma once

#include "workloads/q3_algorithm.h"
#include <vector>
#include <unordered_set>
#include <cstring>

class SsspOnline : public Q3Algorithm {
public:
    SsspOnline(int num_vertices, int source);

    std::vector<int> initial_active_nodes() override;
    bool needs_setup_scan() const override { return false; }

    void begin_round(const std::vector<int>& active_nodes) override;
    void on_batch(const std::vector<Edge>& batch,
                  const std::unordered_set<int>& active_this_round) override;
    std::vector<int> finalize_round() override;
    double diagnostic_value() const override;

    const std::vector<int>& dist() const { return dist_; }

private:
    int num_vertices_;
    int source_;
    int current_hop_ = 0;

    std::vector<int> dist_;            // -1 = 未访问，否则是跳数
    
    // 优化：改成 std::vector<bool>（bitset）而不是 unordered_set
    std::vector<bool> visited_bitmap_;
    
    // next_frontier 保持不变
    std::vector<int> next_frontier_ordered_;
    std::vector<bool> next_frontier_bitmap_;  // 用于 O(1) 检查是否已在 frontier
};
