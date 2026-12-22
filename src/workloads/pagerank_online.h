#pragma once

#include <cstdint>
#include <vector>

#include "workloads/q3_algorithm.h"

class PageRankOnline : public Q3Algorithm {
public:
    PageRankOnline(int num_vertices, double damping, double eps);

    std::vector<int> initial_active_nodes() override;

    // 优化：不再需要 setup 扫描！直接在正式轮次里通过去重获取真实结构出度
    bool needs_setup_scan() const override { return true; }
    void on_setup_batch(const std::vector<Edge>& batch) override;

    void begin_round(const std::vector<int>& active_nodes) override;
    void on_batch(const std::vector<Edge>& batch,
                  const std::unordered_set<int>& active_this_round) override;
    std::vector<int> finalize_round() override;

    double diagnostic_value() const override { return max_abs_delta_absorbed_; }

private:
    int num_vertices_;
    double damping_;
    double eps_;

    std::vector<double> score_;
    std::vector<double> delta_;

    std::vector<int> current_active_;

    std::vector<int> outdeg_;
    std::vector<double> next_delta_;
    std::vector<uint8_t> active_mask_;

    double max_abs_delta_absorbed_ = 0.0;
};