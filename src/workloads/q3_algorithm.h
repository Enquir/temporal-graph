#pragma once

#include <vector>
#include <unordered_set>

#include "graph/temporal_graph.h"

// ============================================================
// Q3Algorithm：Q3"真在线"端到端算法的统一接口
// ============================================================
//
// 设计动机：
//   run_benchmark_snapshot_multiround 要求全部轮次的 active_nodes 提前以
//   round_*.txt 的形式存在于磁盘上——这对"离线预计算好收缩轨迹，只是拿去
//   测I/O代价"的场景没问题，但没法支持"下一轮 active_nodes 依赖当前轮
//   get_graph_snapshot 真实返回了什么边"这种真正交互式的算法驱动。
//
//   这个接口把"跟 QueryEngine/ChunkManager/CachePolicy 打交道的通用部分"
//   （见 main.cpp::run_benchmark_q3_online 这个共享 harness）和
//   "每个算法自己的状态与收敛逻辑"彻底分开：新增一种算法只需要新写一个
//   实现这个接口的类，不需要碰 harness 本身，也不需要在 main.cpp 里堆
//   算法代码——和项目里 CachePolicy（LRU/FIFO/TAC/ChunkGraph）、
//   reorder/*（BFS/StaticBFDS/CausalBFDS）用的是同一种"共享框架 + 可插拔
//   策略"模式，不是新发明的一套东西。
//
// harness 的调用顺序（详见 main.cpp::run_benchmark_q3_online 的实现）：
//
//   auto active = algo->initial_active_nodes();
//
//   if (algo->needs_setup_scan()) {
//       // 一次性全量扫描（active_nodes=nullptr），代价与 cache_policy 无关，
//       // 单独计入 CSV 的 round=-1 行，不与后面按策略有差异的正式轮次混算。
//       query.get_graph_snapshot(t_start, t_end,
//           [&](const std::vector<Edge>& batch){ algo->on_setup_batch(batch); },
//           nullptr, ...);
//   }
//
//   for (round = 0; round < max_rounds && !active.empty(); ++round) {
//       algo->begin_round(active);
//       std::unordered_set<int> active_set(active.begin(), active.end());
//       query.get_graph_snapshot(t_start, t_end,
//           [&](const std::vector<Edge>& batch){ algo->on_batch(batch, active_set); },
//           &active, density_threshold, ...);
//       active = algo->finalize_round();   // 决定下一轮的 active_nodes
//   }
//
// 关于"client 端过滤"的重要约定：
//   get_graph_snapshot 传入 active_nodes 只是用来筛选"候选 chunk"（哪些
//   chunk 值得读），不代表 callback 里收到的边全部来自 active_nodes——
//   同一个 chunk 里可能混着别的 src 的边（reorder 只是把它们物理上聚在
//   一起，不保证一个 chunk 只属于一个 src）。所以 on_batch 收到 batch 后，
//   必须自己按 active_this_round 再筛一遍（检查 e.src 是否在集合里），
//   harness 不会替算法做这件事，也不应该做——这个语义属于算法逻辑，不是
//   查询引擎的职责。
//
// 关于 begin_round 存在的必要性：
//   仅靠 on_batch 里出现过的 src 来判断"这轮谁被处理过"是不够的——如果
//   某个 active 节点这一轮恰好一条出边都没有被返回（真正的 dangling 节点，
//   或者索引里暂时没有命中），它也必须被显式标记为"已处理"（吸收残差、
//   清零），否则会一直卡在 active 集合里出不去，造成死循环。begin_round
//   把"本轮完整的 active 集合"提前交给算法，算法自己在内部存一份，
//   finalize_round 时按这份完整集合收尾，而不是只看 on_batch 里见过的节点。
// ============================================================

class Q3Algorithm {
public:
    virtual ~Q3Algorithm() = default;

    // round 0 的初始活跃集合（PageRank：全部节点；SSSP：{source}）。
    virtual std::vector<int> initial_active_nodes() = 0;

    // 是否需要一次性的 setup 全量扫描（PageRank 需要先算 outdeg；SSSP 不需要）。
    virtual bool needs_setup_scan() const { return false; }
    virtual void on_setup_batch(const std::vector<Edge>& batch) {}

    // harness 在决定好本轮 active_nodes、发起 get_graph_snapshot 之前调用一次，
    // 把完整的本轮活跃集合交给算法（用途见上面"关于 begin_round"的说明）。
    virtual void begin_round(const std::vector<int>& active_nodes) {}

    // get_graph_snapshot 的 callback 在一轮内可能触发多次（流式分批），
    // 每次都调用一次 on_batch，只负责吸收数据、更新内部状态，不返回值。
    virtual void on_batch(const std::vector<Edge>& batch,
                           const std::unordered_set<int>& active_this_round) = 0;

    // 一轮的全部 batch 处理完之后调用一次。算法在这里完成本轮"吸收"计算，
    // 返回下一轮的 active_nodes；返回空 vector 表示已收敛，harness 据此停止循环。
    virtual std::vector<int> finalize_round() = 0;

    // 供 harness 写 CSV 时附加算法自定义的诊断列（可选）。
    // PageRank：本轮吸收的最大 |delta|；SSSP：当前 frontier 大小之类。
    virtual double diagnostic_value() const { return 0.0; }
};
