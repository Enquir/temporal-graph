#include "workloads/sssp_online.h"

SsspOnline::SsspOnline(int num_vertices, int source)
    : num_vertices_(num_vertices), 
      source_(source), 
      dist_(num_vertices, -1),
      visited_bitmap_(num_vertices, false),
      next_frontier_bitmap_(num_vertices, false) {
    if (source_ >= 0 && source_ < num_vertices_) {
        dist_[source_] = 0;
        visited_bitmap_[source_] = true;  // 改成 bitset
    }
}

std::vector<int> SsspOnline::initial_active_nodes() {
    if (source_ < 0 || source_ >= num_vertices_) {
        return {};
    }
    return {source_};
}

void SsspOnline::begin_round(const std::vector<int>& /*active_nodes*/) {
    // 清空 next_frontier
    next_frontier_ordered_.clear();
    
    // 清空 next_frontier_bitmap
    for (int v : next_frontier_ordered_) {
        next_frontier_bitmap_[v] = false;
    }
    std::fill(next_frontier_bitmap_.begin(), next_frontier_bitmap_.end(), false);
}

// 核心优化：用 bitset 替代 unordered_set，每条边从 3 次 hash 查询 → 3 次位检查
void SsspOnline::on_batch(const std::vector<Edge>& batch,
                           const std::unordered_set<int>& active_this_round) {
    for (const auto& e : batch) {
        // 检查 src 是否在活跃集（保持原逻辑，但这里可以优化成 bitset）
        if (active_this_round.find(e.src) == active_this_round.end()) {
            continue;
        }
        
        // 检查 dst 是否已访问：O(1) 位检查而非 hash lookup
        if (visited_bitmap_[e.dst]) {
            continue;
        }
        
        // 检查 dst 是否已在本轮 frontier：O(1) 位检查
        if (!next_frontier_bitmap_[e.dst]) {
            next_frontier_bitmap_[e.dst] = true;
            next_frontier_ordered_.push_back(e.dst);
        }
    }
}

std::vector<int> SsspOnline::finalize_round() {
    ++current_hop_;
    for (int v : next_frontier_ordered_) {
        if (v < 0 || v >= num_vertices_) continue;
        dist_[v] = current_hop_;
        visited_bitmap_[v] = true;  // 标记为已访问
    }
    
    // 清空本轮 frontier 的 bitmap 标记
    for (int v : next_frontier_ordered_) {
        next_frontier_bitmap_[v] = false;
    }
    
    std::vector<int> result = next_frontier_ordered_;
    next_frontier_ordered_.clear();
    
    return result;
}

double SsspOnline::diagnostic_value() const {
    // 可返回最大距离或其他诊断信息
    int max_dist = 0;
    for (int d : dist_) {
        if (d > max_dist) max_dist = d;
    }
    return static_cast<long long>(max_dist);
}