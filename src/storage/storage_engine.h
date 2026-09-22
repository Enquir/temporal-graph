#pragma once

#include <climits>
#include <string>
#include <vector>
#include <memory>
#include <functional>

#include "graph/temporal_graph.h"
#include "index/time_window_directory.h"
#include "index/vertex_sparse_index.h"
#include "storage/chunk_manager.h"
#include "storage/memory_buffer_pool.h"
#include "storage/storage_meta.h"
#include "query/query_engine.h"

// 前向声明：CausalBFDS_V2 的完整定义只在 storage_engine.cpp 里需要
// （构造实例、调用 compute_ordering_persistent），这里用 unique_ptr<不完整类型>
// 即可，避免把整个 causal_bfds_v2.h 引入这个头文件。
class CausalBFDS_V2;

// 重排策略枚举
enum class ReorderMode {
    NONE,         // 无重排，按节点 ID 升序（baseline）
    BFS,          // 纯 BFS 遍历，无任何启发式排序（baseline）
    STATIC_BFDS,  // 静态 BFDS：静态 in-degree 优先级，无时间约束
    CAUSAL_BFDS,  // CausalBFDS：时态衰减出度分数，时间单调递增约束（默认）
    CAUSAL_BFDS_V2,            // CausalBFDS_V2：有界指数衰减出度分数，单窗口独立计算（无状态），不强制时间约束
    CAUSAL_BFDS_V2_PERSISTENT, // CausalBFDS_V2 跨窗口持久化版本：分数按 gamma 衰减后跨窗口累积
};

struct StorageConfig {
    int buffer_capacity = 10000;
    std::string storage_dir;
    int edges_per_chunk = ChunkManager::DEFAULT_EDGES_PER_CHUNK;
    int cache_size = 32;
    BufferMode buffer_mode = BufferMode::HYBRID_MEMGRAPH;
    int segment_size = 16;
    ReorderMode reorder_mode = ReorderMode::CAUSAL_BFDS;  // 默认使用 CausalBFDS
    double lambda = 3.0;  // CausalBFDS_V2 / CAUSAL_BFDS_V2_PERSISTENT 的衰减速率：weight(τ) = exp(-lambda * τ)
    double gamma = 0.5;   // 仅 CAUSAL_BFDS_V2_PERSISTENT 使用：跨窗口遗忘率。
                          // gamma=0 时退化为与 CAUSAL_BFDS_V2（无状态版本）等价的行为，
                          // 可用来验证跨窗口状态管理本身没有引入bug，再去调 gamma。
};

class StorageEngine {
public:
    explicit StorageEngine(const StorageConfig& config, int num_vertices);

    // 显式声明析构函数（在 .cpp 里定义为 = default）：
    // 成员里有 std::unique_ptr<CausalBFDS_V2>，而 CausalBFDS_V2 在这个头文件里
    // 只是前向声明（不完整类型）。如果让编译器在头文件里隐式生成析构函数，
    // unique_ptr 的析构逻辑需要完整类型信息，会编译失败——所以必须把析构函数
    // 声明放在这里、定义放在能看到 CausalBFDS_V2 完整定义的 .cpp 文件里。
    ~StorageEngine();

    static std::unique_ptr<StorageEngine> load_from_disk(const std::string& storage_dir,int cache_size = 32);// 静态工厂方法：从已有磁盘文件恢复

    void ingest(const std::vector<Edge>& edges);
    void flush();
    bool mark_edge_deleted(int src, int dst, long long timestamp);

    std::vector<Edge> get_edges(int u, long long t_start, long long t_end);
    std::vector<int> get_neighbors(int u, long long t_start, long long t_end);
    std::vector<Edge> get_next_active_edges(int u, long long t_current);
    // enable_prefetch：透传给 QueryEngine::get_graph_snapshot，双缓冲预取 ablation 开关。
    // verbose_profile：透传给 QueryEngine::get_graph_snapshot，打印 read/callback/wait
    // 分段耗时，用于诊断双缓冲是否真的把 I/O 藏起来了。详见 query_engine.h 里的说明。
    void get_graph_snapshot(
        long long t_start,
        long long t_end,
        std::function<void(const std::vector<Edge>&)> callback,
        const std::vector<int>* active_nodes = nullptr,
        float density_threshold = 0.3f,
        size_t scan_buffer_size = 64,
        bool enable_prefetch = true,
        bool verbose_profile = false,
        SnapshotProfile* profile_out = nullptr);

    const TimeWindowDirectory& time_window_directory() const;
    const VertexSparseIndex& vertex_sparse_index() const;
    int total_chunks() const;
    int num_vertices() const { return num_vertices_; }
    double get_reorder_time_ms() const { 
        return total_reorder_time_us_ / 1000.0; 
    }

    ChunkManager& chunk_manager();

private:
    StorageConfig config_;
    int num_vertices_ = 0;
    MemoryBufferPool buffer_pool_;

    ChunkManager chunk_manager_;
    TimeWindowDirectory tw_directory_;
    VertexSparseIndex vertex_index_;
    
    int next_window_id_ = 0;
    long long total_edges_ = 0;
    long long min_ts_ = LLONG_MAX;
    long long max_ts_ = LLONG_MIN;
    
    long long total_reorder_time_us_ = 0; 

    // CAUSAL_BFDS_V2_PERSISTENT 专用：跨窗口持久化的重排状态。
    // 惰性构造（只在第一次真正走到该 case 时才 make_unique），其余
    // reorder_mode 下始终保持 nullptr，不产生任何额外开销。
    std::unique_ptr<CausalBFDS_V2> causal_v2_persistent_;

    StorageEngine(const StorageConfig& config, int num_vertices, bool truncate);

    void seal_buffer_();
};