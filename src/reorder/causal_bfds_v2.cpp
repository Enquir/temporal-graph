#include "reorder/causal_bfds_v2.h"
#include <algorithm>
#include <unordered_map>
#include <cmath>

std::vector<int> CausalBFDS_V2::compute_ordering(
    const std::vector<Edge>& window_edges,
    int num_vertices,
    long long window_t_start,
    double lambda,
    bool use_local_sort,
    bool enforce_temporal_constraint)
{
    std::vector<int> ordering(num_vertices, -1);
    if (num_vertices <= 0 || window_edges.empty()) return ordering;

    // ----------------------------------------------------------------
    // Step 1: 计算窗口跨度 span，用于把时间归一化到 [0,1]
    //   span<=0（窗口内所有边同一时刻）时兜底为1，避免除零。
    // ----------------------------------------------------------------
    long long window_t_end = window_t_start;
    for (const auto& e : window_edges) {
        if (e.timestamp > window_t_end) window_t_end = e.timestamp;
    }
    long long span = window_t_end - window_t_start;
    if (span <= 0) span = 1;

    // ----------------------------------------------------------------
    // Step 2: 建图 + 计算有界打分（唯一相对原版改动的地方）
    //
    // causal_score[u] = Σ exp(-lambda * τ)   对 u 的每条出边 (u,v,t)
    //   τ = (t - window_t_start) / span ∈ [0, 1]
    //
    // 单条边贡献上限恰好是 1.0（τ=0 时取到），不随窗口跨度变化——
    // 这就修补了原线性版本"越早的边分数越能无限增长"的问题。
    // 仍然只用 src 的出边累加（out-degree / 传播潜力方向，不变）。
    // ----------------------------------------------------------------
    std::vector<double> causal_score(num_vertices, 0.0);
    std::vector<char>   present(num_vertices, 0);
    std::vector<std::vector<Edge>> out_edges(num_vertices);

    // 提前转换一次，避免在 E 次循环内部重复 cast
    const double double_span = static_cast<double>(span);

    for (const auto& e : window_edges) {
        if (e.src >= 0 && e.src < num_vertices) {
            out_edges[e.src].push_back(e);
            present[e.src] = 1;
            double tau = static_cast<double>(e.timestamp - window_t_start) / double_span;
            // 防御性 clamp：理论上 window_t_end 取自窗口内最大时间戳，
            // 应保证 tau∈[0,1]；但若上游调用方传入的 window_t_start
            // 并非真实数据最小值（例如由外部固定窗口边界决定，而非
            // 从缓冲区内容推出），个别边可能出现 timestamp<window_t_start，
            // 导致 tau 为负、exp(-lambda*tau) 数值爆炸，击穿"有界"设计。
            // 这里做兜底截断，不依赖调用方保证。
            if (tau < 0.0) tau = 0.0;
            causal_score[e.src] += std::exp(-lambda * tau);
        }
        if (e.dst >= 0 && e.dst < num_vertices) {
            present[e.dst] = 1;
        }
    }

    // ----------------------------------------------------------------
    // Step 3: 收集活跃节点，按 causal_score 降序排列
    // ----------------------------------------------------------------
    std::vector<int> present_nodes;
    // 活跃节点数上限为 num_vertices（由下面的 for(v=0..num_vertices) 决定），
    // 用 window_edges.size() reserve 在多重边场景（同窗口内大量重复交互，
    // E >> V）下会造成不必要的堆内存浪费。
    present_nodes.reserve(num_vertices);
    for (int v = 0; v < num_vertices; ++v) {
        if (present[v]) present_nodes.push_back(v);
    }
    if (present_nodes.empty()) return ordering;

    auto score_cmp = [&](int a, int b) {
        if (causal_score[a] != causal_score[b]) return causal_score[a] > causal_score[b];
        return a < b;
    };
    std::sort(present_nodes.begin(), present_nodes.end(), score_cmp);

    std::vector<char> visited(num_vertices, 0);
    std::vector<int>  sequence;
    sequence.reserve(present_nodes.size());

    // ----------------------------------------------------------------
    // Step 4: pick_root —— 选取 causal_score 最高的未访问节点
    // （逻辑与原始 causal_bfds.cpp 完全一致）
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
    // Step 5: BFS 遍历 + causal_score 层内排序
    //
    // enforce_temporal_constraint=true ：时间严格单调递增约束（原版行为）
    // enforce_temporal_constraint=false：不看时间，退化为普通有向图BFS
    //   （Relaxed，与 static_bfds 遍历结构一致，时态感知只体现在打分上）
    //
    // 两种模式共用同一套 global sort / local sort 策略代码，唯一区别是
    // 内层的时间过滤条件是否生效。
    // ----------------------------------------------------------------
    auto run_temporal_bfs = [&](int root) {
        if (root < 0 || root >= num_vertices || visited[root]) return;

        if (!use_local_sort) {
            // 策略1：Global Sort —— 整层扩展完再统一排序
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
                        // enforce_temporal_constraint=false（Relaxed）时不看时间，
                        // 只要 v 未访问就可以扩展——退化为普通有向图BFS
                        if (enforce_temporal_constraint && e.timestamp <= t_u) continue;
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

                std::sort(next_nodes.begin(), next_nodes.end(), score_cmp);

                for (int v : next_nodes) {
                    visited[v] = 1;
                    sequence.push_back(v);
                }
                current_frontier.swap(next_frontier);
            }
        } else {
            // 策略2：Local Sort（默认）—— 每个节点扩展完立即局部排序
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
                        // enforce_temporal_constraint=false（Relaxed）时不看时间，
                        // 只要 v 未访问就可以扩展——退化为普通有向图BFS
                        if (enforce_temporal_constraint && e.timestamp <= t_u) continue;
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

                    std::sort(local_next_nodes.begin(), local_next_nodes.end(), score_cmp);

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
    // Step 6: 主循环 —— 处理多个连通分量
    // （与原始 causal_bfds.cpp 完全一致：剩余<=10%时按分数降序追加，
    //  不再做小规模 BFS）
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
            std::sort(tail.begin(), tail.end(), score_cmp);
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

// ======================================================================
// 跨窗口持久化版本实现
// ======================================================================

CausalBFDS_V2::CausalBFDS_V2(double lambda,
                             double gamma,
                             bool use_local_sort,
                             bool enforce_temporal_constraint)
    : lambda_(lambda),
      gamma_(gamma),
      use_local_sort_(use_local_sort),
      enforce_temporal_constraint_(enforce_temporal_constraint)
{}

void CausalBFDS_V2::ensure_capacity(int num_vertices) {
    if (num_vertices > 0 && static_cast<int>(global_cumulative_score_.size()) < num_vertices) {
        global_cumulative_score_.resize(num_vertices, 0.0);  // 新节点分数补0
    }
}

void CausalBFDS_V2::reset() {
    std::fill(global_cumulative_score_.begin(), global_cumulative_score_.end(), 0.0);
}

std::vector<int> CausalBFDS_V2::compute_ordering_persistent(
    const std::vector<Edge>& window_edges,
    int num_vertices,
    long long window_t_start)
{

    // printf(">>> [DEBUG] CausalBFDS_V2::compute_ordering CALLED, use_local_sort=%d <<<\n", use_local_sort_);
    std::vector<int> ordering(num_vertices, -1);
    if (num_vertices <= 0 || window_edges.empty()) return ordering;

    // Step 0: 扩容（图规模可能比上次调用时更大）
    ensure_capacity(num_vertices);

    // Step 1: 计算窗口跨度（与无状态版本相同）
    long long window_t_end = window_t_start;
    for (const auto& e : window_edges) {
        if (e.timestamp > window_t_end) window_t_end = e.timestamp;
    }
    long long span = window_t_end - window_t_start;
    if (span <= 0) span = 1;
    const double double_span = static_cast<double>(span);
    
    std::vector<char> present(num_vertices, 0);
    std::vector<int> current_out_degree(num_vertices, 0);
    std::vector<std::vector<Edge>> out_edges(num_vertices);
    
    // Step 2: 统计本窗口内的 局部衰减打分 (Local Score)
    std::vector<double> local_score(num_vertices, 0.0);

    for (const auto& e : window_edges) {
        if (e.src >= 0 && e.src < num_vertices) {
            out_edges[e.src].push_back(e);
            present[e.src] = 1;
            current_out_degree[e.src]++; // 统计真实度数
            // current_out_degree[e.dst]++; // 统计真实度数
            double tau = static_cast<double>(e.timestamp - window_t_start) / double_span;
            if (tau < 0.0) tau = 0.0;  // 防御性clamp，理由同无状态版本
            local_score[e.src] += std::exp(-lambda_ * tau);
        }
        if (e.dst >= 0 && e.dst < num_vertices) {
            present[e.dst] = 1;
        }
    }

    // ----------------------------------------------------------------
    // Step 3 ：维持全局历史打分，并生成最终混合分数
    // ----------------------------------------------------------------
    std::vector<int> present_nodes;
    present_nodes.reserve(num_vertices);
    std::vector<double> current_score(num_vertices, 0.0);
    for (int v = 0; v < num_vertices; ++v) {
        if (present[v]) {
            present_nodes.push_back(v);
            // 将本窗口得分累加进全局得分（严格对应老代码 gamma=1 的行为）
            global_cumulative_score_[v] += local_score[v];
            
            // 核心公式：混合局部与全局！
            // 当 gamma=0 时，严格等于 local_score，实验数据和以前的 gamma=0 百分百相同。
            // 当 gamma=1 时，严格等于 global_cumulative_score_，实验数据和以前的 gamma=1 百分百相同。
            current_score[v] = (1.0 - gamma_) * local_score[v] + gamma_ * global_cumulative_score_[v];
        }
    }
    if (present_nodes.empty()) return ordering;

    // 用于 BFS 根节点选择的排序规则：先按当前出度降序，再按 current_score 降序【这个不要了】
    auto root_cmp = [&](int a, int b) {
        if (current_out_degree[a] != current_out_degree[b]) {
            return current_out_degree[a] > current_out_degree[b];
        }
        if (current_score[a] != current_score[b]) {
            return current_score[a] > current_score[b];
        }
        return a < b;
    };

    // 用于 BFS 队列内部邻居排序（保留时态打分逻辑）
    auto score_cmp = [&](int a, int b) {
        if (current_score[a] != current_score[b]) {
            return current_score[a] > current_score[b];
        }
        return a < b;
    };
    std::sort(present_nodes.begin(), present_nodes.end(), score_cmp);

    std::vector<char> visited(num_vertices, 0);
    std::vector<int>  sequence;
    sequence.reserve(present_nodes.size());

    size_t next_root_idx = 0;
    auto pick_root = [&]() -> int {
        while (next_root_idx < present_nodes.size()) {
            int v = present_nodes[next_root_idx];
            if (!visited[v]) return v;
            ++next_root_idx;
        }
        return -1;
    };

    const bool enforce = enforce_temporal_constraint_;
    const bool local_sort = use_local_sort_;

    auto run_bfs = [&](int root) {
        if (root < 0 || root >= num_vertices || visited[root]) return;

        if (!local_sort) {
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
                        if (enforce && e.timestamp <= t_u) continue;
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
                std::sort(next_nodes.begin(), next_nodes.end(), score_cmp);

                for (int v : next_nodes) {
                    visited[v] = 1;
                    sequence.push_back(v);
                }
                current_frontier.swap(next_frontier);
            }
        } else {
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
                        if (enforce && e.timestamp <= t_u) continue;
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

                    std::sort(local_next_nodes.begin(), local_next_nodes.end(), score_cmp);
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

    const int total_present = static_cast<int>(present_nodes.size());
    while (true) {
        int root = pick_root();
        if (root == -1) break;
        run_bfs(root);

        int remaining = total_present - static_cast<int>(sequence.size());
        if (remaining == 0) break;

        double ratio = static_cast<double>(remaining) / static_cast<double>(total_present);
        if (ratio <= 0.10) {
            std::vector<int> tail;
            tail.reserve(remaining);
            for (int v : present_nodes) {
                if (!visited[v]) tail.push_back(v);
            }
            std::sort(tail.begin(), tail.end(), score_cmp);
            for (int v : tail) {
                visited[v] = 1;
                sequence.push_back(v);
            }
            break;
        }
    }

    for (size_t i = 0; i < sequence.size(); ++i) {
        ordering[sequence[i]] = static_cast<int>(i);
    }
    return ordering;
}