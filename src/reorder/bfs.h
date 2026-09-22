#pragma once

#include <vector>
#include "graph/temporal_graph.h"

/**
 * BFS - 广度优先搜索 重排（基础基线）
 *
 * 与 StaticBFDS 相比：
 *   - 不使用任何度数（in-degree/out-degree）进行优先级排序
 *   - 仅使用标准的 FIFO 队列进行纯粹的广度优先搜索
 *   - 仍然能把连通分量聚集在一起，适合作为无启发式（Non-heuristic）的基线对比
 */
class BFS {
public:
    static std::vector<int> compute_ordering(
        const std::vector<Edge>& slice_edges,
        int num_vertices
    );
};