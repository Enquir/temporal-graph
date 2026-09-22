#include "reorder/temporal_bfds.h"

#include <algorithm>
#include <limits>
#include <unordered_map>

std::vector<int> TemporalBFDS::compute_ordering(
    const std::vector<Edge>& slice_edges,
    int num_vertices,
    long long slice_t_start) {
    std::vector<int> ordering(num_vertices, -1);
    if (slice_edges.empty() || num_vertices <= 0) {
        return ordering;
    }

    // Step 1: Compute temporal in-degree within the slice.
    std::vector<int> temporal_in_deg(num_vertices, 0);
    std::vector<char> active(num_vertices, 0);
    for (const auto& edge : slice_edges) {
        ++temporal_in_deg[edge.dst];
        active[edge.src] = 1;
        active[edge.dst] = 1;
    }

    int active_count = 0;
    for (int i = 0; i < num_vertices; ++i) {
        if (active[i]) {
            ++active_count;
        }
    }
    if (active_count == 0) {
        return ordering;
    }

    // Build adjacency lists once; slice_edges are already time-sorted.
    std::vector<std::vector<Edge>> out_edges(num_vertices);
    for (const auto& edge : slice_edges) {
        out_edges[edge.src].push_back(edge);
    }

    std::vector<int> activation_layer(num_vertices, std::numeric_limits<int>::max());
    std::vector<int> order_list;
    order_list.reserve(active_count);

    auto pick_start = [&]() -> int {
        int best = -1;
        int best_deg = -1;
        for (int i = 0; i < num_vertices; ++i) {
            if (!active[i] || activation_layer[i] != std::numeric_limits<int>::max()) {
                continue;
            }
            int deg = temporal_in_deg[i];
            if (deg > best_deg || (deg == best_deg && i < best)) {
                best = i;
                best_deg = deg;
            }
        }
        return best;
    };

    int visited = 0;
    while (visited < active_count) {
        // Step 2: Choose the highest temporal in-degree node as BFS root.
        int start = pick_start();
        if (start < 0) {
            break;
        }

        std::unordered_map<int, long long> current_frontier;
        current_frontier[start] = slice_t_start;
        activation_layer[start] = 0;
        order_list.push_back(start);
        ++visited;

        int layer = 0;
        // Step 3: Temporal BFS with per-path arrival times.
        while (!current_frontier.empty()) {
            std::unordered_map<int, long long> next_frontier;

            for (const auto& pair : current_frontier) {
                int u = pair.first;
                long long arrival = pair.second;
                const auto& adj = out_edges[u];

                auto it = std::upper_bound(adj.begin(), adj.end(), arrival,
                                           [](long long t, const Edge& e) { return t < e.timestamp; });
                for (; it != adj.end(); ++it) {
                    int v = it->dst;
                    if (!active[v] || activation_layer[v] != std::numeric_limits<int>::max()) {
                        continue;
                    }
                    auto found = next_frontier.find(v);
                    if (found == next_frontier.end() || it->timestamp < found->second) {
                        next_frontier[v] = it->timestamp;
                    }
                }
            }

            std::vector<int> next_nodes;
            next_nodes.reserve(next_frontier.size());
            for (const auto& pair : next_frontier) {
                next_nodes.push_back(pair.first);
            }

            std::sort(next_nodes.begin(), next_nodes.end(), [&](int a, int b) {
                int da = temporal_in_deg[a];
                int db = temporal_in_deg[b];
                if (da != db) {
                    return da > db;
                }
                return a < b;
            });

            for (int v : next_nodes) {
                activation_layer[v] = layer + 1;
                order_list.push_back(v);
                ++visited;
            }

            current_frontier = std::move(next_frontier);
            ++layer;
        }

        int remaining = active_count - visited;
        if (remaining <= 0) {
            break;
        }

        double ratio = static_cast<double>(remaining) / static_cast<double>(active_count);
        if (ratio < 0.10) {
            // Step 4: Append remaining low-coverage nodes by in-degree.
            std::vector<int> tail;
            tail.reserve(remaining);
            for (int i = 0; i < num_vertices; ++i) {
                if (active[i] && activation_layer[i] == std::numeric_limits<int>::max()) {
                    tail.push_back(i);
                }
            }

            std::sort(tail.begin(), tail.end(), [&](int a, int b) {
                int da = temporal_in_deg[a];
                int db = temporal_in_deg[b];
                if (da != db) {
                    return da > db;
                }
                return a < b;
            });

            for (int v : tail) {
                activation_layer[v] = layer + 1;
                order_list.push_back(v);
                ++visited;
            }
        }
    }

    for (std::size_t i = 0; i < order_list.size(); ++i) {
        ordering[order_list[i]] = static_cast<int>(i);
    }

    return ordering;
}
