#include "cache/aep_policy.h"

#include <algorithm>
#include <chrono>
#include <climits>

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

AEPPolicy::AEPPolicy(int total_chunks, [[maybe_unused]] int k)
    : total_chunks_(std::max(1, total_chunks)),
      cache_pos_(total_chunks_, -1),
      in_cache_(total_chunks_, 0),
      this_round_h_(total_chunks_, 0),
      latest_h_cache_(total_chunks_, INT_MAX),
      touched_marks_(total_chunks_, 0) {
    cached_list_.reserve(10000);
}

void AEPPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 1;
        cache_pos_[chunk_id] = static_cast<int>(cached_list_.size());
        cached_list_.push_back(chunk_id);
    }
}

void AEPPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 0;
        int idx = cache_pos_[chunk_id];
        int last_chunk = cached_list_.back();
        cached_list_[idx] = last_chunk;
        cache_pos_[last_chunk] = idx;
        cached_list_.pop_back();
        cache_pos_[chunk_id] = -1;
    }
}

void AEPPolicy::on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {
    ScopedUsAccumulator timer(active_stats_us_);
    this_round_h_[chunk_id] += static_cast<int>(active_edges.size());
    if (!touched_marks_[chunk_id]) {
        touched_marks_[chunk_id] = 1;
        touched_chunks_.push_back(chunk_id);
    }
}

void AEPPolicy::on_round_begin() {
    finalize_round_();
}

void AEPPolicy::finalize_round_() {
    // 1. 结算当前在缓存内的 chunks：将本轮累计的活跃数转存为最新一轮活跃数
    for (int cid : cached_list_) {
        latest_h_cache_[cid] = this_round_h_[cid];
    }

    // 2. 结算不在缓存内但在本轮被摸过的 chunks（供将来被 load 时复用）
    for (int cid : touched_chunks_) {
        if (in_cache_[cid]) continue;
        latest_h_cache_[cid] = this_round_h_[cid];
    }

    // 3. 清理本轮状态，准备下一轮统计
    std::fill(this_round_h_.begin(), this_round_h_.end(), 0);
    std::fill(touched_marks_.begin(), touched_marks_.end(), 0);
    touched_chunks_.clear();
}

int AEPPolicy::select_victim() {
    ScopedUsAccumulator timer(victim_select_us_);
    std::lock_guard<std::mutex> lock(mtx_);
    if (cached_list_.empty()) return -1;

    // 单遍扫描：直接找 latest_h 最小的块；若平局，优先淘汰 chunk_id 最小的块
    int best = -1;
    int best_h = INT_MAX;
    for (int cid : cached_list_) {
        int h = latest_h_cache_[cid];
        if (best == -1 || h < best_h || (h == best_h && cid < best)) {
            best_h = h;
            best = cid;
        }
    }
    return best;
}