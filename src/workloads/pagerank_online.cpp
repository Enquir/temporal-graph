#include "workloads/pagerank_online.h"

#include <algorithm>
#include <cmath>
#include <iostream>

PageRankOnline::PageRankOnline(int num_vertices, double damping, double eps)
    : num_vertices_(num_vertices),
      damping_(damping),
      eps_(eps),
      score_(num_vertices, 0.0),
      delta_(num_vertices, 1.0 / static_cast<double>(std::max(1, num_vertices))),
      round_out_targets_(num_vertices) {}

std::vector<int> PageRankOnline::initial_active_nodes() {
    std::vector<int> active(num_vertices_);
    for (int v = 0; v < num_vertices_; ++v) {
        active[v] = v;
    }
    return active;
}

void PageRankOnline::begin_round(const std::vector<int>& active_nodes) {
    current_active_ = active_nodes;
    // 仅清理本轮活跃节点的 targets 缓存，非常快
    for (int u : current_active_) {
        if (u >= 0 && u < num_vertices_) {
            round_out_targets_[u].clear();
        }
    }
}

void PageRankOnline::on_batch(const std::vector<Edge>& batch,
                               const std::unordered_set<int>& active_this_round) {
    for (const auto& e : batch) {
        // 直接追加，不在 batch 处理阶段做去重（避免锁和哈希开销）
        if (active_this_round.find(e.src) != active_this_round.end()) {
            round_out_targets_[e.src].push_back(e.dst);
        }
    }
}

std::vector<int> PageRankOnline::finalize_round() {
    max_abs_delta_absorbed_ = 0.0;
    double total_dangling_mass = 0.0;
    unexpected_empty_out_count_ = 0;

    for (int u : current_active_) {
        if (u < 0 || u >= num_vertices_) continue;

        double du = delta_[u];
        if (du == 0.0) continue;

        max_abs_delta_absorbed_ = std::max(max_abs_delta_absorbed_, std::fabs(du));
        
        score_[u] += (1.0 - damping_) * du;
        delta_[u] = 0.0;

        auto& targets = round_out_targets_[u];
        
        // 核心修复：排序并去重，获取快照内“真实的结构出度”，彻底堵住能量漏洞
        if (!targets.empty()) {
            std::sort(targets.begin(), targets.end());
            targets.erase(std::unique(targets.begin(), targets.end()), targets.end());
        }

        int unique_outdeg = targets.size();

        if (unique_outdeg > 0) {
            double push = damping_ * du / static_cast<double>(unique_outdeg);
            for (int v : targets) {
                if (v >= 0 && v < num_vertices_) {
                    delta_[v] += push;
                }
            }
        } else {
            // Dangling 节点聚合
            total_dangling_mass += du;
        }
    }

    current_active_.clear();

    if (total_dangling_mass > 0.0 && num_vertices_ > 0) {
        double share = damping_ * total_dangling_mass / static_cast<double>(num_vertices_);
        for (int v = 0; v < num_vertices_; ++v) {
            delta_[v] += share;
        }
    }

    std::vector<int> next_active;
    for (int v = 0; v < num_vertices_; ++v) {
        if (std::fabs(delta_[v]) > eps_) {
            next_active.push_back(v);
        }
    }

    return next_active;
}