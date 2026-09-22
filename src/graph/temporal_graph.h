#pragma once

#include <string>
#include <vector>

struct Edge {
    int src;
    int dst;
    long long timestamp;
};

class TemporalGraph {
public:
    void load_from_file(const std::string& filepath);

    const std::vector<Edge>& get_all_edges() const;
    int num_vertices() const;
    long long min_timestamp() const;
    long long max_timestamp() const;

    const std::vector<Edge>& get_out_edges(int u) const;
    const std::vector<long long>& id_map_new_to_old() const;
    void save_id_map(const std::string& path) const;

private:
    std::vector<Edge> edges_;
    std::vector<std::vector<Edge>> out_edges_;
    std::vector<long long> new_to_old_;
    int num_vertices_ = 0;
    long long min_ts_ = 0;
    long long max_ts_ = 0;
};
