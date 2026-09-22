#include "reorder/bfs.h"
#include <queue>

std::vector<int> BFS::compute_ordering(
    const std::vector<Edge>& slice_edges,
    int num_vertices)
{
    std::vector<int> ordering(num_vertices, -1);
    if (num_vertices <= 0 || slice_edges.empty()) return ordering;

    // ----------------------------------------------------------------
    // Step 1: 建图
    // ----------------------------------------------------------------
    std::vector<std::vector<int>> out_adj(num_vertices);
    std::vector<char> present(num_vertices, 0);

    for (const auto& e : slice_edges) {
        if (e.src >= 0 && e.src < num_vertices) present[e.src] = 1;
        if (e.dst >= 0 && e.dst < num_vertices) present[e.dst] = 1;

        if (e.src >= 0 && e.src < num_vertices && e.dst >= 0 && e.dst < num_vertices) {
            out_adj[e.src].push_back(e.dst);
        }
    }

    // ----------------------------------------------------------------
    // Step 2: 收集活跃节点（默认按节点 ID 升序扫描）
    // ----------------------------------------------------------------
    std::vector<int> present_nodes;
    present_nodes.reserve(slice_edges.size());
    for (int v = 0; v < num_vertices; ++v) {
        if (present[v]) present_nodes.push_back(v);
    }
    if (present_nodes.empty()) return ordering;

    std::vector<char> visited(num_vertices, 0);
    std::vector<int>  sequence;
    sequence.reserve(present_nodes.size());

    // ----------------------------------------------------------------
    // Step 3: 执行纯朴素的 FIFO BFS
    // ----------------------------------------------------------------
    for (int root : present_nodes) {
        if (visited[root]) continue;

        std::queue<int> q;
        q.push(root);
        visited[root] = 1;
        sequence.push_back(root);

        while (!q.empty()) {
            int u = q.front();
            q.pop();

            for (int v : out_adj[u]) {
                if (!visited[v]) {
                    visited[v] = 1;
                    q.push(v);
                    sequence.push_back(v);
                }
            }
        }
    }

    // ----------------------------------------------------------------
    // Step 4: 将遍历顺序转为 ordering 映射数组
    // ----------------------------------------------------------------
    for (size_t i = 0; i < sequence.size(); ++i) {
        ordering[sequence[i]] = static_cast<int>(i);
    }

    return ordering;
}