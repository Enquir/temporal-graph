#pragma once

#include <vector>

#include "graph/temporal_graph.h"

class TemporalBFDS {
public:
    static std::vector<int> compute_ordering(
        const std::vector<Edge>& slice_edges,
        int num_vertices,
        long long slice_t_start);
};
