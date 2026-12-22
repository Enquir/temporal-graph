#pragma once

#include <climits>
#include <vector>
#include <mutex>
#include <atomic>

#include "cache/cache_policy.h"

// ============================================================
// AEPPolicy：Active-Edge Priority（活跃边优先级 - Min-H 策略）
// ============================================================
// 直接基于 Chunk 在"上一轮（最近一轮）"产生的活跃边数量进行淘汰判断。
// 淘汰时在当前缓存内寻找活跃边命中数最少的 Chunk；若出现平局，则优先
// 淘汰 Chunk ID 较小者。
// ============================================================

class AEPPolicy : public CachePolicy {
public:
    // 保留 k 参数仅为兼容既有外部接口调用（不再使用滑动窗口趋势）
    explicit AEPPolicy(int total_chunks, int k = 10);

    void on_round_begin() override;
    void on_chunk_loaded(int chunk_id) override;
    void on_chunk_evicted(int chunk_id) override;
    int  select_victim() override;
    void on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) override;

    long long diag_victim_select_us() const override {
        return victim_select_us_.load(std::memory_order_relaxed);
    }
    long long diag_active_stats_us() const override {
        return active_stats_us_.load(std::memory_order_relaxed);
    }
    void diag_reset_timers() override {
        victim_select_us_.store(0, std::memory_order_relaxed);
        active_stats_us_.store(0, std::memory_order_relaxed);
    }

private:
    std::atomic<long long> victim_select_us_{0};
    std::atomic<long long> active_stats_us_{0};

    int total_chunks_ = 0;

    std::vector<int> heap_;
    std::vector<int> heap_pos_;
    std::vector<char> in_cache_;

    // 本轮累加的活跃边计数
    std::vector<int> this_round_h_;
    // 上一轮已结算的活跃边计数（淘汰决策的依据，初始为 INT_MAX 保护刚载入的块）
    std::vector<int> latest_h_cache_;

    // 记录本轮被访问过、但不在缓存中的 chunk，以便轮次结束时同步其最新活跃度
    std::vector<int> touched_chunks_;
    std::vector<char> touched_marks_;

    inline bool higher_evict_priority_(int a, int b) const {
        int ha = latest_h_cache_[a];
        int hb = latest_h_cache_[b];
        if (ha != hb) return ha < hb;
        return a < b;
    }
    void sift_up_(int idx);
    void sift_down_(int idx);

    void finalize_round_();

    std::mutex mtx_;
};