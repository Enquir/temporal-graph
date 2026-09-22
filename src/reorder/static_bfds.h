#pragma once

#include <vector>
#include "graph/temporal_graph.h"

/**
 * StaticBFDS - BFS with Degree Sort（静态版本）
 *
 * 与 CausalBFDS 的区别：
 *   - 使用静态全局 in-degree 作为优先级，而不是时态衰减出度分数
 *   - BFS 不施加时间单调递增约束
 *
 * 作为对照组，验证时态感知重排相对于静态重排的增益。
 *
 * use_local_sort 参数（消融实验用）：
 *   true  = 每扩展完一个节点的邻居立刻局部排序（默认）
 *   false = BFS 一整层扩展完再统一排序
 *   false的时候效果好一些
 */
class StaticBFDS {
public: 
    static std::vector<int> compute_ordering(
        const std::vector<Edge>& slice_edges,
        int num_vertices,
        long long slice_t_start,
        bool use_local_sort = false
    );
};