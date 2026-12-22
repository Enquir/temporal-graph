#include "cache/chunkgraph_policy.h"

#include <cstdint>
#include <chrono>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <algorithm>

#include "graph/temporal_graph.h"

namespace {
constexpr uint32_t kChgsMagic = 0x43474853;  // "CGHS"
constexpr int32_t kChgsVersion = 1;

struct ScopedUsAccumulator {
    std::atomic<long long>& acc;
    std::chrono::high_resolution_clock::time_point t0;
    explicit ScopedUsAccumulator(std::atomic<long long>& a)
        : acc(a), t0(std::chrono::high_resolution_clock::now()) {}
    ~ScopedUsAccumulator() {
        auto t1 = std::chrono::high_resolution_clock::now();
        acc.fetch_add(std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count(),
                      std::memory_order_relaxed);
    }
};
}  // namespace

ChunkGraphPolicy::ChunkGraphPolicy(const std::unordered_map<int, double>& chunk_structural_hotness, 
                                   int total_chunks,
                                   double alpha)
    : alpha_(alpha),
      total_chunks_(std::max(1, total_chunks)),
      hs_vec_(total_chunks_, 0.0),
      hd_vec_(total_chunks_, 0.0),
      queue_pos_(total_chunks_),
      in_cache_(total_chunks_, 0),
      cached_total_hotness_(0.0) {
    for (const auto& kv : chunk_structural_hotness) {
        if (kv.first >= 0 && kv.first < total_chunks_) {
            hs_vec_[kv.first] = kv.second;
        }
    }
}

void ChunkGraphPolicy::on_round_begin() {
    std::lock_guard<std::mutex> lock(mtx_);
    for (int i = 0; i < total_chunks_; ++i) {
        hd_vec_[i] *= 0.5;
    }
    // 每轮开始时快速重算一次总热度（单轮仅执行一次）
    cached_total_hotness_ = 0.0;
    for (int cid : fifo_queue_) {
        cached_total_hotness_ += current_hotness_(cid);
    }
}

void ChunkGraphPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 1;
        fifo_queue_.push_back(chunk_id);
        queue_pos_[chunk_id] = --fifo_queue_.end();
        hd_vec_[chunk_id] += 1.0;
        cached_total_hotness_ += current_hotness_(chunk_id);
    }
}

void ChunkGraphPolicy::on_chunk_hit(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    hd_vec_[chunk_id] += 1.0;
    cached_total_hotness_ += (1.0 - alpha_) * 1.0;
}

void ChunkGraphPolicy::on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id >= 0 && chunk_id < total_chunks_) {
        double delta = static_cast<double>(active_edges.size());
        hd_vec_[chunk_id] += delta;
        if (in_cache_[chunk_id]) {
            cached_total_hotness_ += (1.0 - alpha_) * delta;
        }
    }
}

void ChunkGraphPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 0;
        cached_total_hotness_ -= current_hotness_(chunk_id);
        if (cached_total_hotness_ < 0.0) cached_total_hotness_ = 0.0;
        fifo_queue_.erase(queue_pos_[chunk_id]);
    }
}

int ChunkGraphPolicy::select_victim() {
    ScopedUsAccumulator timer(victim_select_us_);
    std::lock_guard<std::mutex> lock(mtx_);
    
    if (fifo_queue_.empty()) {
        return -1;
    }

    // 1. O(1) 立即求出平均阈值 theta（省掉 1024 次求和遍历）
    double theta = cached_total_hotness_ / static_cast<double>(fifo_queue_.size());

    // 2. 从队首顺序扫描，找到第一个低于平均值的 Chunk 淘汰（通常扫描前几个即命中）
    for (int chunk_id : fifo_queue_) {
        if (current_hotness_(chunk_id) < theta) {
            return chunk_id; 
        }
    }

    // 3. 兜底淘汰队首
    return fifo_queue_.front();
}

std::unordered_map<int, double> ChunkGraphPolicy::compute_structural_hotness(
    const TemporalGraph& graph,
    const VertexSparseIndex& v_index,
    int total_chunks) {

    int num_vertices = graph.num_vertices();
    std::vector<int> indeg(num_vertices, 0);
    std::vector<int> outdeg(num_vertices, 0);

    for (const auto& e : graph.get_all_edges()) {
        if (e.dst >= 0 && e.dst < num_vertices) {
            indeg[e.dst]++;
        }
        if (e.src >= 0 && e.src < num_vertices) {
            outdeg[e.src]++;
        }
    }

    std::vector<double> h_s_vertex(num_vertices, 0.0);
    for (int i = 0; i < num_vertices; ++i) {
        double out = outdeg[i] > 0 ? outdeg[i] : 1.0;
        h_s_vertex[i] = static_cast<double>(indeg[i]) / out;
    }

    // std::vector<double> chunk_hs(total_chunks, 0.0);
    // for (int v = 0; v < num_vertices; ++v) {
    //     auto records = v_index.all_records(v);
    //     for (const auto& rec : records) {
    //         if (rec.chunk_id >= 0 && rec.chunk_id < total_chunks) {
    //             chunk_hs[rec.chunk_id] += h_s_vertex[v];
    //         }
    //     }
    // }

    std::vector<double> chunk_hs(total_chunks, 0.0);
    for (int v = 0; v < num_vertices; ++v) {
        if (outdeg[v] <= 0) continue;

        const auto& records = v_index.all_records(v);
        double total_out = static_cast<double>(outdeg[v]);
        double base_hs = h_s_vertex[v];

        for (const auto& rec : records) {
            if (rec.chunk_id >= 0 && rec.chunk_id < total_chunks && rec.edge_count > 0) {
                // 计算当前 Chunk 内边数占该节点全局总出边的比例
                double weight = static_cast<double>(rec.edge_count) / total_out;
                chunk_hs[rec.chunk_id] += base_hs * weight;
            }
        }
    }

    std::unordered_map<int, double> hs_map;
    hs_map.reserve(static_cast<size_t>(total_chunks));
    for (int c = 0; c < total_chunks; ++c) {
        hs_map[c] = chunk_hs[c];
    }
    return hs_map;
}

std::unordered_map<int, double> ChunkGraphPolicy::compute_structural_hotness(
    const std::vector<int>& indeg,
    const std::vector<int>& outdeg,
    const VertexSparseIndex& v_index,
    int total_chunks) {

    int num_vertices = static_cast<int>(outdeg.size());
    std::vector<double> h_s_vertex(num_vertices, 0.0);
    for (int i = 0; i < num_vertices; ++i) {
        double out = outdeg[i] > 0 ? outdeg[i] : 1.0;
        int in_val = (i < static_cast<int>(indeg.size())) ? indeg[i] : 0;
        h_s_vertex[i] = static_cast<double>(in_val) / out;
    }

    std::vector<double> chunk_hs(total_chunks, 0.0);
    for (int v = 0; v < num_vertices; ++v) {
        if (outdeg[v] <= 0) continue;

        const auto& records = v_index.all_records(v);
        double total_out = static_cast<double>(outdeg[v]);
        double base_hs = h_s_vertex[v];

        for (const auto& rec : records) {
            if (rec.chunk_id >= 0 && rec.chunk_id < total_chunks && rec.edge_count > 0) {
                double weight = static_cast<double>(rec.edge_count) / total_out;
                chunk_hs[rec.chunk_id] += base_hs * weight;
            }
        }
    }

    std::unordered_map<int, double> hs_map;
    hs_map.reserve(static_cast<size_t>(total_chunks));
    for (int c = 0; c < total_chunks; ++c) {
        hs_map[c] = chunk_hs[c];
    }
    return hs_map;
}

void ChunkGraphPolicy::save_structural_hotness(
    const std::unordered_map<int, double>& hs_map,
    int total_chunks,
    const std::string& path) {

    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("ChunkGraphPolicy::save_structural_hotness: failed to write: " + path);
    }

    uint32_t magic = kChgsMagic;
    int32_t version = kChgsVersion;
    int32_t size = total_chunks;
    out.write(reinterpret_cast<const char*>(&magic), sizeof(uint32_t));
    out.write(reinterpret_cast<const char*>(&version), sizeof(int32_t));
    out.write(reinterpret_cast<const char*>(&size), sizeof(int32_t));

    for (int c = 0; c < total_chunks; ++c) {
        double v = 0.0;
        auto it = hs_map.find(c);
        if (it != hs_map.end()) {
            v = it->second;
        }
        out.write(reinterpret_cast<const char*>(&v), sizeof(double));
    }

    if (!out) {
        throw std::runtime_error("ChunkGraphPolicy::save_structural_hotness: I/O error writing: " + path);
    }
}

std::unordered_map<int, double> ChunkGraphPolicy::load_structural_hotness(
    const std::string& path,
    int total_chunks) {

    std::ifstream in(path, std::ios::binary);
    if (!in) {
        std::cerr << "[ChunkGraph] Warning: structural hotness file not found at "
                  << path << ". Using uniform default structural hotness (1.0).\n";
        std::unordered_map<int, double> uniform;
        uniform.reserve(static_cast<size_t>(total_chunks));
        for (int i = 0; i < total_chunks; ++i) {
            uniform[i] = 1.0;
        }
        return uniform;
    }

    uint32_t magic = 0;
    int32_t version = 0;
    int32_t size = 0;
    in.read(reinterpret_cast<char*>(&magic), sizeof(uint32_t));
    in.read(reinterpret_cast<char*>(&version), sizeof(int32_t));
    in.read(reinterpret_cast<char*>(&size), sizeof(int32_t));

    if (!in || magic != kChgsMagic || version != kChgsVersion) {
        throw std::runtime_error("ChunkGraphPolicy::load_structural_hotness: corrupted file: " + path);
    }
    if (size != total_chunks) {
        throw std::runtime_error("ChunkGraphPolicy::load_structural_hotness: chunk count mismatch: " + path);
    }

    std::vector<double> temp(size);
    in.read(reinterpret_cast<char*>(temp.data()), static_cast<std::streamsize>(size) * sizeof(double));
    if (!in) {
        throw std::runtime_error("ChunkGraphPolicy::load_structural_hotness: I/O error reading body: " + path);
    }

    std::unordered_map<int, double> hs_map;
    hs_map.reserve(static_cast<size_t>(size));
    for (int i = 0; i < size; ++i) {
        hs_map[i] = temp[i];
    }
    return hs_map;
}