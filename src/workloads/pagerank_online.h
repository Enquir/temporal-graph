#pragma once

#include <cstdint>
#include <vector>

#include "workloads/q3_algorithm.h"

class PageRankOnline : public Q3Algorithm {
public:
    PageRankOnline(int num_vertices, double damping, double eps);

    std::vector<int> initial_active_nodes() override;

    // 优化：不再需要 setup 扫描！直接在正式轮次里通过去重获取真实结构出度
    bool needs_setup_scan() const override { return false; }
    void on_setup_batch(const std::vector<Edge>& batch) override {}

    void begin_round(const std::vector<int>& active_nodes) override;
    void on_batch(const std::vector<Edge>& batch,
                  const std::unordered_set<int>& active_this_round) override;
    std::vector<int> finalize_round() override;

    double diagnostic_value() const override { return max_abs_delta_absorbed_; }

    int64_t unexpected_empty_out_count() const { return unexpected_empty_out_count_; }

private:
    int num_vertices_;
    double damping_;
    double eps_;

    std::vector<double> score_;
    std::vector<double> delta_;

    std::vector<int> current_active_;
    
    // 核心优化：将 unordered_map 替换为二维扁平数组，极大幅度降低内存开销和哈希分配延迟
    std::vector<std::vector<int>> round_out_targets_;

    double max_abs_delta_absorbed_ = 0.0;
    int64_t unexpected_empty_out_count_ = 0; 
};