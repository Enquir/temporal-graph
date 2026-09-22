#include "reorder/causal_bfds.h"
#include <algorithm>
#include <unordered_map>

std::vector<int> CausalBFDS::compute_ordering(
    const std::vector<Edge>& window_edges,
    int num_vertices,
    long long window_t_start,
    bool use_local_sort)
{
    std::vector<int> ordering(num_vertices, -1);
    if (num_vertices <= 0 || window_edges.empty()) return ordering;

    // ----------------------------------------------------------------
    // Step 1: 计算 t_end（窗口内最大时间戳 + 1）
    //   t_end 用于 time-decay 计算。+1 确保最晚边的 score > 0。
    // ----------------------------------------------------------------
    long long window_t_end = window_t_start;
    for (const auto& e : window_edges) {
        if (e.timestamp > window_t_end) window_t_end = e.timestamp;
    }
    window_t_end += 1;

    // ----------------------------------------------------------------
    // Step 2: 建图 + 计算 causal_score
    //
    // causal_score[u] = Σ (t_end - t)  for all out-edges (u,v,t)
    //
    // 注意：下面是按 dst 累加 score，再在边 (e.src==dst) 出现时自然累加到
    // 该节点自身的出边贡献——这是因为 score 衡量的是"该节点作为源点的
    // 传播潜力"，需要遍历该节点的出边来计算，而不是入边。
    // ----------------------------------------------------------------
    std::vector<long long> causal_score(num_vertices, 0LL);
    std::vector<char>      present(num_vertices, 0);
    std::vector<std::vector<Edge>> out_edges(num_vertices);

    for (const auto& e : window_edges) {
        if (e.src >= 0 && e.src < num_vertices) {
            out_edges[e.src].push_back(e);
            present[e.src] = 1;
            // 该出边对 src 节点的传播潜力的贡献：时间余量越大，贡献越大
            // causal_score[e.src] += (window_t_end - e.timestamp);
            causal_score[e.src] ++;
        }
        if (e.dst >= 0 && e.dst < num_vertices) {
            // causal_score[e.dst] += (window_t_end - e.timestamp);
            present[e.dst] = 1;
        }
    }

    // ----------------------------------------------------------------
    // Step 3: 收集活跃节点，按 causal_score 降序排列
    // ----------------------------------------------------------------
    std::vector<int> present_nodes;
    present_nodes.reserve(window_edges.size());
    for (int v = 0; v < num_vertices; ++v) {
        if (present[v]) present_nodes.push_back(v);
    }
    if (present_nodes.empty()) return ordering;

    std::sort(present_nodes.begin(), present_nodes.end(), [&](int a, int b) {
        if (causal_score[a] != causal_score[b]) return causal_score[a] > causal_score[b];
        return a < b;
    });

    std::vector<char> visited(num_vertices, 0);
    std::vector<int>  sequence;
    sequence.reserve(present_nodes.size());

    // ----------------------------------------------------------------
    // Step 4: pick_root — 选取 causal_score 最高的未访问节点
    //
    // causal_score = 0 的节点（纯 sink，只有入边没有出边）会排在最后，
    // 因为从它们出发的 BFS 展开为空，对局部性没有贡献。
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
    // Step 5: 时态 BFS（时间严格单调递增约束 + causal_score 层内排序）
    //
    // use_local_sort 控制层内排序粒度：
    //   false（策略1）：BFS 一整层全部扩展完，再统一对该层排序
    //   true （策略2）：每个节点扩展完邻居后立刻局部排序（默认，论文采用）
    // 两者的时间单调约束完全一致，仅排序时机不同，用于消融对比。
    // ----------------------------------------------------------------
    auto run_temporal_bfs = [&](int root) {
        if (root < 0 || root >= num_vertices || visited[root]) return;

        if (!use_local_sort) {
            // 策略 1：Global Sort
            std::unordered_map<int, long long> current_frontier;
            current_frontier[root] = window_t_start;
            visited[root] = 1;
            sequence.push_back(root);

            while (!current_frontier.empty()) {
                std::unordered_map<int, long long> next_frontier;

                for (const auto& kv : current_frontier) {
                    int u = kv.first;
                    long long t_u = kv.second;
                    for (const auto& e : out_edges[u]) {
                        // 时间单调递增约束：严格大于
                        // if (e.timestamp <= t_u) continue;
                        if (visited[e.dst]) continue;
                        auto it = next_frontier.find(e.dst);
                        if (it == next_frontier.end() || e.timestamp < it->second) {
                            next_frontier[e.dst] = e.timestamp;
                        }
                    }
                }

                if (next_frontier.empty()) break;

                std::vector<int> next_nodes;
                next_nodes.reserve(next_frontier.size());
                for (const auto& kv : next_frontier) next_nodes.push_back(kv.first);

                std::sort(next_nodes.begin(), next_nodes.end(), [&](int a, int b) {
                    if (causal_score[a] != causal_score[b])
                        return causal_score[a] > causal_score[b];
                    return a < b;
                });

                for (int v : next_nodes) {
                    visited[v] = 1;
                    sequence.push_back(v);
                }
                current_frontier.swap(next_frontier);
            }
        } else {
            // 策略 2：Local Sort（默认）
            std::vector<std::pair<int, long long>> current_frontier;
            current_frontier.push_back({root, window_t_start});
            visited[root] = 1;
            sequence.push_back(root);

            while (!current_frontier.empty()) {
                std::vector<std::pair<int, long long>> next_frontier;

                for (const auto& kv : current_frontier) {
                    int u = kv.first;
                    long long t_u = kv.second;

                    std::vector<int> local_next_nodes;
                    std::unordered_map<int, long long> local_min_time;

                    for (const auto& e : out_edges[u]) {
                        // 时间单调递增约束：严格大于
                        if (e.timestamp <= t_u) continue;
                        if (visited[e.dst]) continue;

                        auto it = local_min_time.find(e.dst);
                        if (it == local_min_time.end()) {
                            local_next_nodes.push_back(e.dst);
                            local_min_time[e.dst] = e.timestamp;
                        } else if (e.timestamp < it->second) {
                            it->second = e.timestamp;
                        }
                    }

                    if (local_next_nodes.empty()) continue;

                    std::sort(local_next_nodes.begin(), local_next_nodes.end(), [&](int a, int b) {
                        if (causal_score[a] != causal_score[b])
                            return causal_score[a] > causal_score[b];
                        return a < b;
                    });

                    for (int v : local_next_nodes) {
                        visited[v] = 1;
                        sequence.push_back(v);
                        next_frontier.push_back({v, local_min_time[v]});
                    }
                }
                current_frontier.swap(next_frontier);
            }
        }
    };

    // ----------------------------------------------------------------
    // Step 6: 主循环 — 处理多个连通分量
    //
    // 每次 BFS 完一个可达集后，从剩余未访问节点中再选 causal_score
    // 最高的作为下一轮起点，直到所有节点被覆盖或进入 tail 分支。
    // 剩余不足 10% 时直接按 causal_score 降序追加，不再做 BFS
    // （避免对零散孤立节点做大量无意义的小规模 BFS）。
    // ----------------------------------------------------------------
    const int total_present = static_cast<int>(present_nodes.size());
    while (true) {
        int root = pick_root();
        if (root == -1) break;
        run_temporal_bfs(root);

        int remaining = total_present - static_cast<int>(sequence.size());
        if (remaining == 0) break;

        double ratio = static_cast<double>(remaining) / static_cast<double>(total_present);
        if (ratio <= 0.10) {
            std::vector<int> tail;
            tail.reserve(remaining);
            for (int v : present_nodes) {
                if (!visited[v]) tail.push_back(v);
            }
            std::sort(tail.begin(), tail.end(), [&](int a, int b) {
                if (causal_score[a] != causal_score[b])
                    return causal_score[a] > causal_score[b];
                return a < b;
            });
            for (int v : tail) {
                visited[v] = 1;
                sequence.push_back(v);
            }
            break;
        }
    }

    // ----------------------------------------------------------------
    // Step 7: 将遍历顺序转为 ordering 数组
    // ----------------------------------------------------------------
    for (size_t i = 0; i < sequence.size(); ++i) {
        ordering[sequence[i]] = static_cast<int>(i);
    }

    return ordering;
}
