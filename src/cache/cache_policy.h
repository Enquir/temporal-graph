#pragma once

#include <vector>
#include "graph/temporal_graph.h"

// ============================================================
// CachePolicy：Chunk 缓存替换策略的统一接口
// ============================================================
//
// 命名说明：用 "Cache...Policy" 而不是 "Eviction.../Replacement..."，
// 一是和 LRUPolicy / FIFOPolicy / TACPolicy 的命名格式对齐（X + Policy），
// 二是语义上仍然对应文献里的 "cache replacement policy"（P-OPT、ARC、
// 2Q、LIRS 等背书文献的标准术语），不影响论文里的措辞。
//
// ChunkManager 只负责“存 / 取 / 替换谁”的执行动作，不负责“该替换哪个
// chunk”的判断逻辑——判断逻辑由某个 CachePolicy 实现类决定。
// ChunkManager 在该发生 hook 的地方（chunk 加载 / 命中 / 被替换出缓存、
// 以及 Q3 扫描时的 active 边统计）统一调用这一组接口，具体某个策略里
// 这些函数干不干活、干多少活，完全由该策略自己决定：
//
//   - LRUPolicy / FIFOPolicy：on_chunk_hit / on_active_stats 等大多是
//     空实现或 O(1) 的链表操作，开销可忽略。
//   - TACPolicy：on_active_stats 里真正维护滚动窗口历史、proximity_score
//     等一整套统计。
//
// 这样多种策略可以共用同一套调用点，互相之间不产生额外开销，方便消融
// 实验直接切换策略对比，不用为每个策略单独改 ChunkManager 内部逻辑。
//
// 生命周期与所有权：
//   CachePolicy 实例不由 ChunkManager 创建或持有所有权，ChunkManager
//   只保存一个裸指针（不会 delete 它）。ChunkManager 内部自带一个
//   LRUPolicy 实例作为缺省策略（保持原有行为不变），外部可以通过
//   set_cache_policy() 换成别的实现。
// ============================================================

class CachePolicy {
public:
    virtual ~CachePolicy() = default;

    // 每一轮 Q3 扫描（get_graph_snapshot 一次调用）开始时调用一次。
    // TAC 用它来推进内部的“轮次”计数；LRU/FIFO 不需要，留空实现。
    virtual void on_round_begin() {}

    // chunk 首次从磁盘读入缓存时调用（cache miss，读盘之后）。
    virtual void on_chunk_loaded(int chunk_id) {}

    // chunk 缓存命中时调用（区别于首次加载）。
    // LRU 用它把该 chunk 挪到自己内部顺序的最前面；FIFO 不需要，留空。
    virtual void on_chunk_hit(int chunk_id) {}

    // chunk 被替换出缓存时调用，供策略清理自己维护的内部状态
    // （比如从自己的顺序链表里移除这个 chunk_id）。
    // 注意：TAC 的“最近 k 轮历史”不在这里清空——那份历史独立于缓存
    // 生命周期维护，chunk 被替换出去后历史依然保留，供之后重新加载时使用。
    virtual void on_chunk_evicted(int chunk_id) {}

    // 从当前缓存里的 chunk 集合中选出一个替换目标（victim）。
    // 返回 -1 表示当前没有可替换的 chunk（例如缓存为空，理论上不会被调用到）。
    virtual int select_victim() = 0;

    // Q3 扫描时，每读入一个 chunk（已按时间窗口过滤）就调用一次，
    // 汇报这个 chunk 里有哪些边命中了本轮 active_nodes。
    // 只有 TAC/ChunkGraph 这类需要按轮统计的策略会真正处理这个信息，
    // LRU/FIFO 留空实现，调用开销可忽略。
    virtual void on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {}

    // ------------------------------------------------------------
    // 诊断专用 hook（可选覆写）：TAC/ChunkGraph 的 select_victim() /
    // on_active_stats() 比 LRU/FIFO 做了明显更重的计算，这两个方法把
    // "这两个 hook 各自累计花了多少微秒"暴露出来，供 benchmark-q3-online
    // 按轮次采集、写入 CSV，用于诊断墙钟时间差异的根因。
    // LRU/FIFO 不覆写，永远返回 0。
    // ------------------------------------------------------------
    virtual long long diag_victim_select_us() const { return 0; }
    virtual long long diag_active_stats_us() const { return 0; }
    virtual void diag_reset_timers() {}
};