#pragma once

#include <string>
#include <vector>
#include <list>
#include <mutex>
#include <atomic>
#include <limits>
#include <unordered_map>
#include "cache/cache_policy.h"
#include "index/vertex_sparse_index.h"

class ChunkGraphPolicy : public CachePolicy {
public:
    ChunkGraphPolicy(const std::unordered_map<int, double>& chunk_structural_hotness, 
                     int total_chunks,
                     double alpha = 0.5);

    void on_round_begin() override;
    void on_chunk_loaded(int chunk_id) override;
    void on_chunk_hit(int chunk_id) override;
    void on_chunk_evicted(int chunk_id) override;
    int select_victim() override;
    
    void on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) override;

    long long diag_victim_select_us() const override {
        return victim_select_us_.load(std::memory_order_relaxed);
    }
    void diag_reset_timers() override {
        victim_select_us_.store(0, std::memory_order_relaxed);
    }

    static std::unordered_map<int, double> compute_structural_hotness(
        const TemporalGraph& graph,
        const VertexSparseIndex& v_index,
        int total_chunks);

    static std::unordered_map<int, double> compute_structural_hotness(
        const std::vector<int>& indeg,
        const std::vector<int>& outdeg,
        const VertexSparseIndex& v_index,
        int total_chunks);

    static void save_structural_hotness(
        const std::unordered_map<int, double>& hs_map,
        int total_chunks,
        const std::string& path);

    static std::unordered_map<int, double> load_structural_hotness(
        const std::string& path,
        int total_chunks);

private:
    static constexpr double kInfHotness = std::numeric_limits<double>::infinity();

    double alpha_;
    int total_chunks_;

    std::vector<double> hs_vec_;
    std::vector<double> hd_vec_;

    int cap_ = 4096;
    int next_slot_ = 0;
    int live_count_ = 0;
    std::vector<int> slot_of_;
    std::vector<int> slot_to_chunk_;
    std::vector<double> tree_;
    std::vector<char> in_cache_;

    double cached_total_hotness_ = 0.0;

    std::atomic<long long> victim_select_us_{0};

    inline double current_hotness_(int chunk_id) const {
        return alpha_ * hs_vec_[chunk_id] + (1.0 - alpha_) * hd_vec_[chunk_id];
    }
    void update_leaf_(int slot, double val);
    void compact_and_maybe_grow_();

    std::mutex mtx_;
};