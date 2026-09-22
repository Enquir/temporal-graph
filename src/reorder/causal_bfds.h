#pragma once
#include "graph/temporal_graph.h"
#include <vector>

/**
 * CausalBFDS - BFS with Time-Decayed Out-Degree Score
 *
 * 核心区别于 TemporalBFDS（早期版本，已废弃）：
 *   - TemporalBFDS 用 temporal in-degree 作优先级（节点"收到多少"）
 *   - CausalBFDS   用 time-decayed out-degree score 作优先级（节点"能传播多少"）
 *
 * Score(u) = Σ (t_end - t)  for all out-edges (u, v, t) in this window
 *
 * 设计动机（时态图特有，静态图不存在此问题）：
 *   在时态图中，一个节点成为好的 BFS 起点的条件不是"被多少人指向"（in-degree），
 *   而是"它能向时间轴上多远的未来传播影响"。一条出边在时刻 t 发出，
 *   它的传播余量是 (t_end - t)：越早发出，后续可触发的多跳路径越多。
 *   静态图中不存在 t_end 和时间余量的概念，因此该 score 是时态图特有的度量。
 *
 * 与静态 BFDS 的对比实验意义：
 *   若 CausalBFDS 产生更大的 BFS 树（更高覆盖率），说明 in-degree/静态度数
 *   不是时态图上的有效传播潜力代理指标，time-decayed score 更符合时态图的
 *   因果传播结构。这是论文核心方法的理论贡献。
 *
 * use_local_sort 参数（消融实验用）：
 *   true  = 策略2，每扩展完一个节点的邻居立刻局部排序（默认，性能更优）
 *   false = 策略1，BFS 一整层扩展完再统一排序（经典做法，作对照）
 *   两种策略产出的语义相同，仅排序粒度不同，用于验证局部排序是否影响重排质量。
 */
class CausalBFDS {
public:
    /**
     * 计算单个 time window（Seal 时的缓冲区）内的节点排列顺序。
     *
     * @param window_edges   该窗口内所有边（已按时间戳排序）
     * @param num_vertices   图的总节点数
     * @param window_t_start 该窗口的起始时间戳
     * @param use_local_sort 层内排序策略，默认 true（见上方说明）
     * @return ordering      ordering[old_node_id] = new_position
     *                       不在该窗口中的节点返回 -1
     */
    static std::vector<int> compute_ordering(
        const std::vector<Edge>& window_edges,
        int num_vertices,
        long long window_t_start,
        bool use_local_sort = true
    );
};
