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
                     int total_chunks, int cache_size, int sample_step, bool enable_decay)
    : vsi_(vsi),
      num_vertices_(num_vertices),
      total_chunks_(std::max(1, total_chunks)),
      cache_size_(cache_size),
      sample_step_(std::max(1, sample_step)),
      enable_decay_(enable_decay),
      heap_pos_(total_chunks_, -1),
      in_cache_(total_chunks_, 0),
      proximity_score_(total_chunks_, 0),
      visited_bitmap_((static_cast<size_t>(std::max(0, num_vertices)) + 63) / 64, 0) {
    heap_.reserve(std::max(16, cache_size_ + 1));
}

void TACPolicy::sift_up_(int idx) {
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

void TACPolicy::sift_down_(int idx) {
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

void TACPolicy::on_chunk_loaded(int chunk_id) {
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

void TACPolicy::on_chunk_evicted(int chunk_id) {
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
        proximity_score_[chunk_id] = 0;
        if (idx < static_cast<int>(heap_.size())) {
            sift_up_(idx);
            sift_down_(idx);
        }
    }
}

void TACPolicy::on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {
    ScopedUsAccumulator timer(active_stats_us_);
    std::lock_guard<std::mutex> lock(mtx_);

    if (static_cast<int>(heap_.size()) < cache_size_) {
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

        size_t idx = static_cast<size_t>(v) >> 6;
        uint64_t mask = 1ULL << (v & 63);
        if (visited_bitmap_[idx] & mask) continue;
        visited_bitmap_[idx] |= mask;

        const auto& records = vsi_.all_records(v);
        for (const auto& rec : records) {
            int cid = rec.chunk_id;
            if (cid >= 0 && cid < total_chunks_ && in_cache_[cid]) {
                proximity_score_[cid] += sample_step_;
                sift_down_(heap_pos_[cid]);
            }
        }
    }
}

void TACPolicy::on_round_begin() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (enable_decay_) {
        for (int cid : heap_) {
            proximity_score_[cid] >>= 1;
        }
    } else {
        for (int cid : heap_) {
            proximity_score_[cid] = 0;
        }
    }
    for (int i = static_cast<int>(heap_.size()) / 2 - 1; i >= 0; --i) {
        sift_down_(i);
    }
    std::fill(visited_bitmap_.begin(), visited_bitmap_.end(), 0);
}

int TACPolicy::select_victim() {
    ScopedUsAccumulator timer(victim_select_us_);
    std::lock_guard<std::mutex> lock(mtx_);
    if (heap_.empty()) return -1;
    ++total_victim_calls_;
    return heap_[0];
}