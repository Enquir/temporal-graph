#include "reorder/static_bfds.h"

#include <limits>
#include <vector>
#include <algorithm>

std::vector<int> StaticBFDS::compute_ordering(
    const std::vector<Edge>& slice_edges,
    int num_vertices,
    long long /*slice_t_start*/,
    bool use_local_sort)
{
    std::vector<int> ordering(num_vertices, -1);
    if (num_vertices <= 0 || slice_edges.empty()) return ordering;

    // ----------------------------------------------------------------
    // Step 1: 建图 + 计算静态 in-degree
    // 静态图中以 in-degree 作为节点重要性/优先级的代理指标
    // ----------------------------------------------------------------
    std::vector<int> in_degree(num_vertices, 0);
    std::vector<char> present(num_vertices, 0);
    std::vector<std::vector<int>> out_adj(num_vertices); // 静态BFS不需要存时间戳
    std::vector<long long> min_timestamp(num_vertices, std::numeric_limits<long long>::max());

    for (const auto& e : slice_edges) {
        if (e.src >= 0 && e.src < num_vertices) present[e.src] = 1;
        if (e.dst >= 0 && e.dst < num_vertices) present[e.dst] = 1;

        if (e.src >= 0 && e.src < num_vertices && e.dst >= 0 && e.dst < num_vertices) {
            out_adj[e.src].push_back(e.dst);
            // in_degree[e.dst]++;
            in_degree[e.src]++;
            if (e.timestamp < min_timestamp[e.src]) {
                min_timestamp[e.src] = e.timestamp;
            }
        }
    }

    // ----------------------------------------------------------------
    // Step 2: 收集活跃节点，按 in-degree 降序排列
    // ----------------------------------------------------------------

    auto node_cmp = [&](int a, int b) {
        if (in_degree[a] != in_degree[b]) return in_degree[a] > in_degree[b];      
        return a < b; // 默认使用映射后的内部 ID 升序
    };

    std::vector<int> present_nodes;
    present_nodes.reserve(num_vertices);
    for (int v = 0; v < num_vertices; ++v) {
        if (present[v]) present_nodes.push_back(v);
    }
    if (present_nodes.empty()) return ordering;

    // std::sort(present_nodes.begin(), present_nodes.end(), [&](int a, int b) {
    //     if (in_degree[a] != in_degree[b]) return in_degree[a] > in_degree[b];
    //     return a < b; // 相同度数时保证稳定性
    // });
    
    std::sort(present_nodes.begin(), present_nodes.end(), node_cmp);

    std::vector<char> visited(num_vertices, 0);
    std::vector<int>  sequence;
    sequence.reserve(present_nodes.size());

    // ----------------------------------------------------------------
    // Step 3: pick_root — 选取 in-degree 最高的未访问节点
    // ----------------------------------------------------------------
    size_t next_root_idx = 0;
    auto pick_root = [&]() -> int {
        while (next_root_idx < present_nodes.size()) {
            int v = present_nodes[next_root_idx];
            if (!visited[v]) return v;
            ++next_root_idx;
        }
        return -1;
    };

    // ----------------------------------------------------------------
    // Step 4: 静态 BFS（无时间约束 + in-degree 排序）
    // ----------------------------------------------------------------
    auto run_static_bfs = [&](int root) {
        if (root < 0 || root >= num_vertices || visited[root]) return;

        if (!use_local_sort) {
            // 策略 1：Global Sort (层级排序)
            std::vector<int> current_frontier;
            current_frontier.push_back(root);
            visited[root] = 1;
            sequence.push_back(root);

            while (!current_frontier.empty()) {
                std::vector<int> next_frontier;

                for (int u : current_frontier) {
                    for (int v : out_adj[u]) {
                        if (!visited[v]) {
                            visited[v] = 1; // 立即标记，防止在同层被多条边重复添加
                            next_frontier.push_back(v);
                        }
                    }
                }

                if (next_frontier.empty()) break;

                // 层内统一排序
                // std::sort(next_frontier.begin(), next_frontier.end(), [&](int a, int b) {
                //     if (in_degree[a] != in_degree[b]) return in_degree[a] > in_degree[b];
                //     return a < b;
                // });
                std::sort(next_frontier.begin(), next_frontier.end(), node_cmp);

                for (int v : next_frontier) {
                    sequence.push_back(v);
                }
                current_frontier.swap(next_frontier);
            }
        } else {
            // 策略 2：Local Sort（局部排序，默认）
            std::vector<int> current_frontier;
            current_frontier.push_back(root);
            visited[root] = 1;
            sequence.push_back(root);

            while (!current_frontier.empty()) {
                std::vector<int> next_frontier;

                for (int u : current_frontier) {
                    std::vector<int> local_next_nodes;

                    for (int v : out_adj[u]) {
                        if (!visited[v]) {
                            visited[v] = 1; // 立即标记
                            local_next_nodes.push_back(v);
                        }
                    }

                    if (local_next_nodes.empty()) continue;

                    // 单个节点扩展出的邻居局部排序
                    // std::sort(local_next_nodes.begin(), local_next_nodes.end(), [&](int a, int b) {
                    //     if (in_degree[a] != in_degree[b]) return in_degree[a] > in_degree[b];
                    //     return a < b;
                    // });
                    std::sort(local_next_nodes.begin(), local_next_nodes.end(), node_cmp);

                    for (int v : local_next_nodes) {
                        sequence.push_back(v);
                        next_frontier.push_back(v);
                    }
                }
                current_frontier.swap(next_frontier);
            }
        }
    };

    // ----------------------------------------------------------------
    // Step 5: 主循环 — 处理多个连通分量 (与 CausalBFDS 对齐)
    // ----------------------------------------------------------------
    const int total_present = static_cast<int>(present_nodes.size());
    while (true) {
        int root = pick_root();
        if (root == -1) break;
        run_static_bfs(root);

        int remaining = total_present - static_cast<int>(sequence.size());
        if (remaining == 0) break;

        // 最后不足 10% 的零散/孤立节点直接降序追加，不再做无意义的 BFS 开销
        double ratio = static_cast<double>(remaining) / static_cast<double>(total_present);
        if (ratio <= 0.10) {
            std::vector<int> tail;
            tail.reserve(remaining);
            for (int v : present_nodes) {
                if (!visited[v]) tail.push_back(v);
            }
            // std::sort(tail.begin(), tail.end(), [&](int a, int b) {
            //     if (in_degree[a] != in_degree[b]) return in_degree[a] > in_degree[b];
            //     return a < b;
            // });
            std::sort(tail.begin(), tail.end(), node_cmp);
            for (int v : tail) {
                visited[v] = 1;
                sequence.push_back(v);
            }
            break;
        }
    }

    // ----------------------------------------------------------------
    // Step 6: 将遍历顺序转为 ordering 数组
    // ----------------------------------------------------------------
    for (size_t i = 0; i < sequence.size(); ++i) {
        ordering[sequence[i]] = static_cast<int>(i);
    }

    return ordering;
}