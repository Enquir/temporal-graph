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
      heap_pos_(total_chunks_, -1),
      in_cache_(total_chunks_, 0),
      this_round_h_(total_chunks_, 0),
      latest_h_cache_(total_chunks_, INT_MAX),
      touched_marks_(total_chunks_, 0) {
    heap_.reserve(10000);
}

void AEPPolicy::sift_up_(int idx) {
    int cid = heap_[idx];
    while (idx > 0) {
        int parent = (idx - 1) >> 1;
        int pcid = heap_[parent];
        if (!higher_evict_priority_(cid, pcid)) break;
        heap_[idx] = pcid;
        heap_pos_[pcid] = idx;
        idx = parent;
    }
    heap_[idx] = cid;
    heap_pos_[cid] = idx;
}

void AEPPolicy::sift_down_(int idx) {
    int n = static_cast<int>(heap_.size());
    int cid = heap_[idx];
    while (true) {
        int left = (idx << 1) + 1;
        if (left >= n) break;
        int best_child = left;
        int right = left + 1;
        if (right < n && higher_evict_priority_(heap_[right], heap_[left])) {
            best_child = right;
        }
        int ccid = heap_[best_child];
        if (!higher_evict_priority_(ccid, cid)) break;
        heap_[idx] = ccid;
        heap_pos_[ccid] = idx;
        idx = best_child;
    }
    heap_[idx] = cid;
    heap_pos_[cid] = idx;
}

void AEPPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id < 0 || chunk_id >= total_chunks_) return;
    if (!in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 1;
        int idx = static_cast<int>(heap_.size());
        heap_.push_back(chunk_id);
        heap_pos_[chunk_id] = idx;
        sift_up_(idx);
    }
}

void AEPPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id < 0 || chunk_id >= total_chunks_) return;
    if (in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 0;
        int idx = heap_pos_[chunk_id];
        int last_idx = static_cast<int>(heap_.size()) - 1;
        if (idx != last_idx) {
            int last_chunk = heap_[last_idx];
            heap_[idx] = last_chunk;
            heap_pos_[last_chunk] = idx;
        }
        heap_.pop_back();
        heap_pos_[chunk_id] = -1;
        if (idx < static_cast<int>(heap_.size())) {
            sift_up_(idx);
            sift_down_(idx);
        }
    }
}

void AEPPolicy::on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {
    ScopedUsAccumulator timer(active_stats_us_);
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id < 0 || chunk_id >= total_chunks_) return;
    this_round_h_[chunk_id] += static_cast<int>(active_edges.size());
    if (!touched_marks_[chunk_id]) {
        touched_marks_[chunk_id] = 1;
        touched_chunks_.push_back(chunk_id);
    }
}

void AEPPolicy::on_round_begin() {
    std::lock_guard<std::mutex> lock(mtx_);
    finalize_round_();
}

void AEPPolicy::finalize_round_() {
    // 1. 结算当前在缓存内的 chunks：将本轮累计的活跃数转存为最新一轮活跃数
    for (int cid : heap_) {
        latest_h_cache_[cid] = this_round_h_[cid];
    }

    // 2. 结算不在缓存内但在本轮被摸过的 chunks（供将来被 load 时复用）
    for (int cid : touched_chunks_) {
        if (in_cache_[cid]) continue;
        latest_h_cache_[cid] = this_round_h_[cid];
    }

    // 3. 按最新 latest_h_cache_ 原地 O(M) 重建最小堆
    for (int i = static_cast<int>(heap_.size()) / 2 - 1; i >= 0; --i) {
        sift_down_(i);
    }

    // 4. 清理本轮状态，准备下一轮统计
    std::fill(this_round_h_.begin(), this_round_h_.end(), 0);
    std::fill(touched_marks_.begin(), touched_marks_.end(), 0);
    touched_chunks_.clear();
}

int AEPPolicy::select_victim() {
    ScopedUsAccumulator timer(victim_select_us_);
    std::lock_guard<std::mutex> lock(mtx_);
    if (heap_.empty()) return -1;
    return heap_[0];
}