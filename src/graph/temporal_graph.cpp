#include "graph/temporal_graph.h"

#include <algorithm>
#include <cctype>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <unordered_map>

void TemporalGraph::load_from_file(const std::string& filepath) {
    edges_.clear();
    out_edges_.clear();
    new_to_old_.clear();
    num_vertices_ = 0;
    min_ts_ = 0;
    max_ts_ = 0;

    std::ifstream in(filepath);
    if (!in) {
        throw std::runtime_error("Failed to open data file: " + filepath);
    }

    std::unordered_map<long long, int> id_map;
    int next_id = 0;
    std::vector<Edge> raw_edges;

    std::string line;
    while (std::getline(in, line)) {
        if (line.empty() || line[0] == '#') {
            continue;
        }
        std::istringstream iss(line);
        long long src_raw = 0;
        long long dst_raw = 0;
        long long ts = 0;
        if (!(iss >> src_raw >> dst_raw >> ts)) {
            continue;
        }
        auto it_src = id_map.find(src_raw);
        if (it_src == id_map.end()) {
            it_src = id_map.emplace(src_raw, next_id).first;
            new_to_old_.push_back(src_raw);
            ++next_id;
        }
        auto it_dst = id_map.find(dst_raw);
        if (it_dst == id_map.end()) {
            it_dst = id_map.emplace(dst_raw, next_id).first;
            new_to_old_.push_back(dst_raw);
            ++next_id;
        }
        raw_edges.push_back({it_src->second, it_dst->second, ts});
    }

    num_vertices_ = next_id;
    edges_ = std::move(raw_edges);

    if (edges_.empty()) {
        min_ts_ = 0;
        max_ts_ = 0;
        out_edges_.assign(num_vertices_, {});
        return;
    }

    std::sort(edges_.begin(), edges_.end(), [](const Edge& a, const Edge& b) {
        if (a.timestamp != b.timestamp) {
            return a.timestamp < b.timestamp;
        }
        if (a.src != b.src) {
            return a.src < b.src;
        }
        return a.dst < b.dst;
    });

    min_ts_ = edges_.front().timestamp;
    max_ts_ = edges_.back().timestamp;

    out_edges_.assign(num_vertices_, {});
    for (const auto& e : edges_) {
        out_edges_[e.src].push_back(e);
    }
}

const std::vector<Edge>& TemporalGraph::get_all_edges() const {
    return edges_;
}

int TemporalGraph::num_vertices() const {
    return num_vertices_;
}

long long TemporalGraph::min_timestamp() const {
    return min_ts_;
}

long long TemporalGraph::max_timestamp() const {
    return max_ts_;
}

const std::vector<Edge>& TemporalGraph::get_out_edges(int u) const {
    static const std::vector<Edge> kEmpty;
    if (u < 0 || u >= static_cast<int>(out_edges_.size())) {
        return kEmpty;
    }
    return out_edges_[u];
}

const std::vector<long long>& TemporalGraph::id_map_new_to_old() const {
    return new_to_old_;
}

void TemporalGraph::save_id_map(const std::string& path) const {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("Failed to write: " + path);
    }

    int32_t count = static_cast<int32_t>(new_to_old_.size());
    out.write(reinterpret_cast<const char*>(&count), sizeof(int32_t));
    for (long long raw_id : new_to_old_) {
        int64_t value = static_cast<int64_t>(raw_id);
        out.write(reinterpret_cast<const char*>(&value), sizeof(int64_t));
    }
}
