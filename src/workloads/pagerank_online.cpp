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
      outdeg_(num_vertices, 0),
      next_delta_(num_vertices, 0.0),
      active_mask_(num_vertices, 0) {}

std::vector<int> PageRankOnline::initial_active_nodes() {
    std::vector<int> active(num_vertices_);
    for (int v = 0; v < num_vertices_; ++v) {
        active[v] = v;
    }
    return active;
}

void PageRankOnline::on_setup_batch(const std::vector<Edge>& batch) {
    for (const auto& e : batch) {
        if (e.src >= 0 && e.src < num_vertices_) {
            ++outdeg_[e.src];
        }
    }
}

void PageRankOnline::begin_round(const std::vector<int>& active_nodes) {
    current_active_ = active_nodes;
    for (int u : current_active_) {
        if (u >= 0 && u < num_vertices_) {
            active_mask_[u] = 1;
        }
    }
}

void PageRankOnline::on_batch(const std::vector<Edge>& batch,
                               const std::unordered_set<int>& active_this_round) {
    (void)active_this_round;
    for (const auto& e : batch) {
        int u = e.src;
        int v = e.dst;
        if (u >= 0 && u < num_vertices_ && active_mask_[u]) {
            int deg = outdeg_[u];
            if (deg > 0 && v >= 0 && v < num_vertices_) {
                next_delta_[v] += damping_ * delta_[u] / static_cast<double>(deg);
            }
        }
    }
}

std::vector<int> PageRankOnline::finalize_round() {
    max_abs_delta_absorbed_ = 0.0;
    double total_dangling_mass = 0.0;

    for (int u : current_active_) {
        if (u < 0 || u >= num_vertices_) continue;
        active_mask_[u] = 0;

        double du = delta_[u];
        if (du == 0.0) continue;

        max_abs_delta_absorbed_ = std::max(max_abs_delta_absorbed_, std::fabs(du));
        
        score_[u] += (1.0 - damping_) * du;
        delta_[u] = 0.0;

        if (outdeg_[u] == 0) total_dangling_mass += du;
    }

    current_active_.clear();

    double share = 0.0;
    if (total_dangling_mass > 0.0 && num_vertices_ > 0) {
        share = damping_ * total_dangling_mass / static_cast<double>(num_vertices_);
    }

    std::vector<int> next_active;
    for (int v = 0; v < num_vertices_; ++v) {
        double nd = next_delta_[v] + share;
        next_delta_[v] = 0.0;
        if (nd != 0.0) {
            delta_[v] += nd;
        }
        if (std::fabs(delta_[v]) > eps_) {
            next_active.push_back(v);
        }
    }

    return next_active;
}