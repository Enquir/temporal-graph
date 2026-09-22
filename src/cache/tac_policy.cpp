#include "cache/tac_policy.h"
#include <algorithm>
#include <chrono>

namespace {
struct ScopedUsAccumulator {
    std::atomic<long long>& acc;
    std::chrono::high_resolution_clock::time_point t0;
    explicit ScopedUsAccumulator(std::atomic<long long>& a)
        : acc(a), t0(std::chrono::high_resolution_clock::now()) {}
    ~ScopedUsAccumulator() {
        auto t1 = std::chrono::high_resolution_clock::now();
        acc.fetch_add(std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count(),
                      std::memory_order_relaxed);
    }
};
}  // namespace

TACPolicy::TACPolicy(const VertexSparseIndex& vsi, int num_vertices,
                     int total_chunks, int cache_size, int sample_step,bool enable_decay)
    : vsi_(vsi),
      num_vertices_(num_vertices),
      total_chunks_(std::max(1, total_chunks)),
      cache_size_(cache_size),
      sample_step_(std::max(1, sample_step)),
      enable_decay_(enable_decay),
      cache_pos_(total_chunks_, -1),
      in_cache_(total_chunks_, 0),
      proximity_score_(total_chunks_, 0),
      visited_bitmap_((static_cast<size_t>(std::max(0, num_vertices)) + 63) / 64, 0) {
          cached_list_.reserve(10000);
      }

void TACPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 1;
        cache_pos_[chunk_id] = static_cast<int>(cached_list_.size());
        cached_list_.push_back(chunk_id);
    }
}

void TACPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 0;
        int idx = cache_pos_[chunk_id];
        int last_chunk = cached_list_.back();
        cached_list_[idx] = last_chunk;
        cache_pos_[last_chunk] = idx;
        cached_list_.pop_back();
        cache_pos_[chunk_id] = -1;
        // [260824 新增] 淘汰时清零。配合 on_round_begin 现在只衰减
        // cached_list_ 里的 chunk：一个 chunk 一旦被淘汰，分数就此定格
        // 在 0，不会继续衰减，也不会带着淘汰前的残留值等着被重新加载。
        // 语义上更干净——分数只反映"这个 chunk 持续被缓存以来积累的
        // 邻近度"，不掺杂淘汰前的历史，重新加载回来的 chunk 一律从零起步。
        proximity_score_[chunk_id] = 0;
    }
}

void TACPolicy::on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {
    ScopedUsAccumulator timer(active_stats_us_);

    if (static_cast<int>(cached_list_.size()) < cache_size_) {
        ++proximity_scoring_skipped_calls_;
        return;
    }

    int last_v = -1;
    size_t edge_count = active_edges.size();
    size_t step = static_cast<size_t>(sample_step_);

    for (size_t i = 0; i < edge_count; i += step) {
        int v = active_edges[i].dst;
        if (static_cast<unsigned>(v) >= static_cast<unsigned>(num_vertices_) || v == last_v) continue;
        last_v = v;

        // 【优化】：位运算加速 (>> 6 代替 / 64, & 63 代替 % 64)
        size_t idx = static_cast<size_t>(v) >> 6;
        uint64_t mask = 1ULL << (v & 63);
        if (visited_bitmap_[idx] & mask) continue;
        visited_bitmap_[idx] |= mask;

        const auto& records = vsi_.all_records(v);
        if (records.size() <= 1) continue;

        for (const auto& rec : records) {
            int cid = rec.chunk_id;
            if (in_cache_[cid]) {
                proximity_score_[cid] += sample_step_;
            }
        }
    }
}

void TACPolicy::on_round_begin() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (enable_decay_) {
        for (int cid : cached_list_) {
            proximity_score_[cid] >>= 1;// 实验组：折半衰减，保留跨轮拓扑动量
        }
    } else {
        for (int cid : cached_list_) {
            proximity_score_[cid] = 0;// 对照组：关闭衰减，每轮开局全部清零
        }
    }
    std::fill(visited_bitmap_.begin(), visited_bitmap_.end(), 0);
}

int TACPolicy::select_victim() {
    ScopedUsAccumulator timer(victim_select_us_);
    std::lock_guard<std::mutex> lock(mtx_);
    if (cached_list_.empty()) return -1;
    ++total_victim_calls_;

    // 【代码核心优化：寄存器 min_score 直比】
    // 消灭循环内 1024 次对 proximity_score_[best] 的重复内存加载
    int best = cached_list_[0];
    int min_score = proximity_score_[best];
    size_t n = cached_list_.size();

    for (size_t i = 1; i < n; ++i) {
        int cid = cached_list_[i];
        int s = proximity_score_[cid];
        if (s < min_score || (s == min_score && cid < best)) {
            min_score = s;
            best = cid;
        }
    }
    return best;
}