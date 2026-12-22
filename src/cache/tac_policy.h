#pragma once

#include <climits>
#include <vector>
#include <mutex>
#include <atomic>
#include <cstdint>

#include "cache/cache_policy.h"
#include "graph/temporal_graph.h"
#include "index/vertex_sparse_index.h"

// ============================================================
// TACPolicy：Topology-Aware Cache（拓扑感知缓存）
// ============================================================
//
// [260823 重新定位] 这个类原来是"Temporally-Aware Cache"的三层字典序
// 实现（冷块判断 -> 物理连续性 -> 拓扑邻近度）。经过对四档消融
// （纯 Tier1 / Tier1+2 / 完整 3 层 / 纯 Tier3）的正式对比实验后发现：
// 纯拓扑邻近度信号（原来的 Tier3）单独使用时，命中率和端到端耗时
// 全面超过其余三档——说明对 Q3 这种全窗口迭代扫描的访问模式，
// "这个 chunk 现在是否和正在访问的图结构区域接近"比"这个 chunk 最近
// 是否还活跃"是更强的信号。据此把 TAC 收敛成纯粹的拓扑邻近度淘汰
// 策略，"TAC"这个名字保留，含义从 Temporally-Aware 改成
// Topology-Aware——继续用这个名字是为了不用把已经在论文草稿/组会
// 记录里用惯的名字全部改掉，但要清楚这是一个概念上的转变。
//
// 原来的"Tier1（H(v) 冷块/趋势判断）"已经拆分成独立的 AEPPolicy
// （Active-Edge Priority，见 aep_policy.h/.cpp），对应 GraphSD 的
// "活跃边优先级评分"思路，作为和 ChunkGraph 并列的对比基线，不再
// 混在 TAC 内部当作某一"层"。物理连续性（原 Tier2）在纯 Tier3 的
// 实测里从未真正影响过淘汰结果（proximity 分数本身已经能区分绝大多数
// 平局），一并去掉。
//
// 核心逻辑：
//   对当前缓存里的每个 chunk 维护一个 proximity_score_（本轮内，有多少
//   条边的目标节点同时也落在其它已缓存 chunk 里，通过 VertexSparseIndex
//   反查发现拓扑关联）。select_victim() 直接在全部缓存 chunk 里线性
//   扫描，淘汰 proximity_score_ 最低的那个（平局按 chunk id 决胜）。
//
// 幂律步长采样（sample_step）：
//   活跃边里真正需要查 VertexSparseIndex 反查表的，不必是全部——自然图
//   的边高度集中在少数结构核心节点上，全量查表边际收益低但 CPU 开销高。
//   这里按固定步长（每 sample_step 条边取 1 条）做子采样，命中分数按
//   步长补偿放大，用一个运行时参数换查表次数。sample_step 越大，CPU
//   开销越低，但采样越稀疏、理论上可能损失一部分排序精度——这个折中点
//   需要用敏感性实验找，所以是构造函数参数，不是编译期常量
//   （[260822] 早期实现里这是写死的 constexpr，每换一个值要改代码重
//   编译；现在改成运行时参数，配合脚本可以直接扫）。
// ============================================================

class TACPolicy : public CachePolicy {
public:
    TACPolicy(const VertexSparseIndex& vsi, int num_vertices,
              int total_chunks, int cache_size,
              int sample_step = 32,
              bool enable_decay = true);

    void on_round_begin() override;
    void on_chunk_loaded(int chunk_id) override;
    void on_chunk_evicted(int chunk_id) override;
    int  select_victim() override;
    void on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) override;

    long long total_victim_calls() const { return total_victim_calls_; }
    size_t    proximity_chunks_count() const { return proximity_score_.size(); }
    // 诊断用：因"缓存还没填满"被跳过打分的次数（还没真正开始淘汰，
    // 先不花这个 CPU），用来验证这个优化到底生不生效、生效多少。
    long long proximity_scoring_skipped_calls() const { return proximity_scoring_skipped_calls_; }
    int       sample_step() const { return sample_step_; }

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

    const VertexSparseIndex& vsi_;
    int num_vertices_;
    int total_chunks_ = 0;
    int cache_size_ = 0;
    int sample_step_ = 64;
    bool enable_decay_ = true;

    long long total_victim_calls_ = 0;
    long long proximity_scoring_skipped_calls_ = 0;

    // std::vector<int> cached_list_;
    // std::vector<int> cache_pos_;
    // std::vector<char> in_cache_;
    //加了个堆优化
    std::vector<int> heap_;
    std::vector<int> heap_pos_;
    std::vector<char> in_cache_;

    std::vector<int> proximity_score_;
    std::vector<uint64_t> visited_bitmap_;

    inline bool higher_evict_priority_(int a, int b) const {
        int sa = proximity_score_[a];
        int sb = proximity_score_[b];
        if (sa != sb) return sa < sb;
        return a < b;
    }
    void sift_up_(int idx);
    void sift_down_(int idx);

    std::mutex mtx_;
};
