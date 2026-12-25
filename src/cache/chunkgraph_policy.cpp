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
      cap_(4096),
      next_slot_(0),
      live_count_(0),
      slot_of_(total_chunks_, -1),
      slot_to_chunk_(cap_, -1),
      tree_(2 * cap_, kInfHotness),
      in_cache_(total_chunks_, 0),
      cached_total_hotness_(0.0) {
    for (const auto& kv : chunk_structural_hotness) {
        if (kv.first >= 0 && kv.first < total_chunks_) {
            hs_vec_[kv.first] = kv.second;
        }
    }
}

void ChunkGraphPolicy::update_leaf_(int slot, double val) {
    int pos = cap_ + slot;
    tree_[pos] = val;
    for (pos >>= 1; pos >= 1; pos >>= 1) {
        tree_[pos] = std::min(tree_[pos << 1], tree_[(pos << 1) | 1]);
    }
}

void ChunkGraphPolicy::compact_and_maybe_grow_() {
    std::vector<int> live;
    live.reserve(static_cast<size_t>(live_count_));
    for (int s = 0; s < next_slot_; ++s) {
        int cid = slot_to_chunk_[s];
        if (cid != -1) {
            live.push_back(cid);
        }
    }
    while (static_cast<int>(live.size()) * 2 >= cap_) {
        cap_ <<= 1;
    }

    slot_to_chunk_.assign(cap_, -1);
    tree_.assign(2 * cap_, kInfHotness);

    next_slot_ = static_cast<int>(live.size());
    live_count_ = next_slot_;
    for (int s = 0; s < next_slot_; ++s) {
        int cid = live[s];
        slot_of_[cid] = s;
        slot_to_chunk_[s] = cid;
        tree_[cap_ + s] = current_hotness_(cid);
    }
    for (int i = cap_ - 1; i >= 1; --i) {
        tree_[i] = std::min(tree_[i << 1], tree_[(i << 1) | 1]);
    }
}

void ChunkGraphPolicy::on_round_begin() {
    std::lock_guard<std::mutex> lock(mtx_);
    for (int i = 0; i < total_chunks_; ++i) {
        hd_vec_[i] *= 0.5;
    }
    cached_total_hotness_ = 0.0;
    for (int s = 0; s < next_slot_; ++s) {
        int cid = slot_to_chunk_[s];
        if (cid != -1) {
            double h = current_hotness_(cid);
            cached_total_hotness_ += h;
            tree_[cap_ + s] = h;
        } else {
            tree_[cap_ + s] = kInfHotness;
        }
    }
    for (int s = next_slot_; s < cap_; ++s) {
        tree_[cap_ + s] = kInfHotness;
    }
    for (int i = cap_ - 1; i >= 1; --i) {
        tree_[i] = std::min(tree_[i << 1], tree_[(i << 1) | 1]);
    }
}

void ChunkGraphPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id < 0 || chunk_id >= total_chunks_) return;
    if (!in_cache_[chunk_id]) {
        if (next_slot_ >= cap_) {
            compact_and_maybe_grow_();
        }
        in_cache_[chunk_id] = 1;
        int slot = next_slot_++;
        slot_of_[chunk_id] = slot;
        slot_to_chunk_[slot] = chunk_id;
        ++live_count_;
        hd_vec_[chunk_id] += 1.0;
        double h = current_hotness_(chunk_id);
        cached_total_hotness_ += h;
        update_leaf_(slot, h);
    }
}

void ChunkGraphPolicy::on_chunk_hit(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id < 0 || chunk_id >= total_chunks_) return;
    hd_vec_[chunk_id] += 1.0;
    if (in_cache_[chunk_id]) {
        cached_total_hotness_ += (1.0 - alpha_) * 1.0;
        update_leaf_(slot_of_[chunk_id], current_hotness_(chunk_id));
    }
}

void ChunkGraphPolicy::on_active_stats(int chunk_id, const std::vector<Edge>& active_edges) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id >= 0 && chunk_id < total_chunks_) {
        double delta = static_cast<double>(active_edges.size());
        hd_vec_[chunk_id] += delta;
        if (in_cache_[chunk_id]) {
            cached_total_hotness_ += (1.0 - alpha_) * delta;
            update_leaf_(slot_of_[chunk_id], current_hotness_(chunk_id));
        }
    }
}

void ChunkGraphPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (chunk_id < 0 || chunk_id >= total_chunks_) return;
    if (in_cache_[chunk_id]) {
        in_cache_[chunk_id] = 0;
        cached_total_hotness_ -= current_hotness_(chunk_id);
        if (cached_total_hotness_ < 0.0) cached_total_hotness_ = 0.0;
        int slot = slot_of_[chunk_id];
        slot_of_[chunk_id] = -1;
        slot_to_chunk_[slot] = -1;
        --live_count_;
        update_leaf_(slot, kInfHotness);
    }
}

int ChunkGraphPolicy::select_victim() {
    ScopedUsAccumulator timer(victim_select_us_);
    std::lock_guard<std::mutex> lock(mtx_);

    if (live_count_ <= 0) {
        return -1;
    }

    double theta = cached_total_hotness_ / static_cast<double>(live_count_);
    int idx = 1;
    if (tree_[1] < theta) {
        while (idx < cap_) {
            int left = idx << 1;
            idx = (tree_[left] < theta) ? left : (left | 1);
        }
    } else {
        while (idx < cap_) {
            int left = idx << 1;
            idx = (tree_[left] < kInfHotness) ? left : (left | 1);
        }
    }
    return slot_to_chunk_[idx - cap_];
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