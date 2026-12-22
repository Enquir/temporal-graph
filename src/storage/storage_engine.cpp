#include "storage/storage_engine.h"

#include <chrono>
#include <climits>
#include <algorithm>
#include <filesystem>
#include <stdexcept>

#include "query/query_engine.h"
#include "reorder/bfs.h"
#include "reorder/causal_bfds.h"
#include "reorder/static_bfds.h"
#include "reorder/causal_bfds_v2.h"
// #include "reorder/temporal_bfds.h"

// 公开构造函数用于转发
StorageEngine::StorageEngine(const StorageConfig& config, int num_vertices)
    : StorageEngine(config, num_vertices, true) {}

// 私有构造函数，truncate 可控
StorageEngine::StorageEngine(const StorageConfig& config, int num_vertices, bool truncate)
    : config_(config),
      num_vertices_(num_vertices),
      buffer_pool_(config.buffer_mode, config.buffer_capacity, config.segment_size),
      chunk_manager_(config.storage_dir, config.edges_per_chunk, truncate, config.cache_size),
      vertex_index_(num_vertices) {}

// 析构函数：必须在这里定义（而不是让头文件隐式生成），因为此时
// CausalBFDS_V2 的完整定义已经通过上面的 #include 可见，
// unique_ptr<CausalBFDS_V2> 的析构逻辑才能正常生成。
StorageEngine::~StorageEngine() = default;

// 写入路径
void StorageEngine::ingest(const std::vector<Edge>& edges) {
    total_edges_ += static_cast<long long>(edges.size());
    for (const auto& edge : edges) {
        if (edge.timestamp < min_ts_) min_ts_ = edge.timestamp;
        if (edge.timestamp > max_ts_) max_ts_ = edge.timestamp;
        if (buffer_pool_.append(edge)) {
            seal_buffer_();
        }
    }
}

void StorageEngine::flush() {
    if (buffer_pool_.size() > 0) {
        seal_buffer_();
    }

    chunk_manager_.flush_all_dirty();
    
    std::filesystem::path base(config_.storage_dir);
    std::filesystem::path index_dir = base / "index";
    std::filesystem::create_directories(index_dir);

    tw_directory_.save((index_dir / "time_window_directory.bin").string());
    vertex_index_.save((index_dir / "vertex_sparse_index.bin").string());

    StorageMeta meta;
    meta.edges_per_chunk = config_.edges_per_chunk;
    meta.num_vertices = num_vertices_;
    meta.num_edges = total_edges_;
    meta.min_timestamp = (min_ts_ == LLONG_MAX) ? 0 : min_ts_;
    meta.max_timestamp = (max_ts_ == LLONG_MIN) ? 0 : max_ts_;
    meta.total_windows = static_cast<int32_t>(tw_directory_.size());
    meta.total_chunks = static_cast<int32_t>(chunk_manager_.total_chunks());
    meta.save((index_dir / "storage_meta.bin").string());
}

bool StorageEngine::mark_edge_deleted(int src, int dst, long long timestamp) {
    // 返回值语义：
    //   true  —— 找到匹配边并成功标记（含"本来就已经是删除状态"的幂等情况）
    //   false —— 没有找到匹配的 (src, dst, timestamp)，或 src 越界；
    //            这是正常的查询结果，不代表错误，不修改任何数据
    // 只有真正的数据损坏 / I/O 失败（由 ChunkManager::read_chunk_raw 等
    // 内部调用抛出）才会以异常形式向上传播，风格上与 ChunkManager 保持一致。
    if (src < 0 || src >= num_vertices_) {
        return false;
    }
// Step 1：通过 vertex_index_ 拿到 src 节点在磁盘上的全部记录（跨所有窗口）。
    // query_after(src, LLONG_MIN, ...) 等价于"查询该节点从最早到最晚的全部记录"。
    auto records = vertex_index_.query_after(src, LLONG_MIN, tw_directory_);

    // Step 2：逐个候选 chunk 定位目标边
    for (const auto& record : records) {
        // 必须用 read_chunk_raw，而不是 read_chunk：
        // record.offset 是该节点边在 chunk 内【原始 DiskEdge 数组】里的起始下标。如果这里改用 read_chunk()（过滤后的 vector<Edge>），
        // 一旦该 chunk 内有更早的边已经被标记删除，过滤后的下标就会和 record.offset 错位。
        auto raw = chunk_manager_.read_chunk_raw(record.chunk_id);

        int start = record.offset;
        int end   = std::min(record.offset + record.edge_count,
                              static_cast<int>(raw.size()));

        for (int i = start; i < end; ++i) {
            const DiskEdge& d = raw[i];
            if (d.is_deleted()) {
                continue;  // 已经删除过的边直接跳过，不重复匹配
            }
            if (d.src == src && d.dst == dst && d.timestamp() == timestamp) {
                // i 就是该边在 chunk 内原始数组的下标，即 body_offset
                return chunk_manager_.mark_edge_deleted_at(record.chunk_id, i);
            }
        }
    }

    // 没有任何记录匹配 (src, dst, timestamp)：不修改任何数据，安全返回 false
    return false;
}

// ------------------------------------------------------------
// get_graph_snapshot（Q3）内部走 read_chunks_sequential -> read_chunk，
// 而 read_chunk 现在统一经过共享的 fetch_raw_chunk_ 通道，只要目标
// chunk 曾经被读取过一次（无论通过 read_chunk 还是 read_chunk_raw），
// 缓存里的 raw_edges 与磁盘内容之间的一致性都由 dirty 标记保证，
// 不存在"绕过缓存读到旧数据"的路径。
// ------------------------------------------------------------

std::vector<Edge> StorageEngine::get_edges(int u, long long t_start, long long t_end) {
    QueryEngine query(chunk_manager_, tw_directory_, vertex_index_);
    return query.get_edges(u, t_start, t_end);
}

std::vector<int> StorageEngine::get_neighbors(int u, long long t_start, long long t_end) {
    QueryEngine query(chunk_manager_, tw_directory_, vertex_index_);
    return query.get_neighbors(u, t_start, t_end);
}

std::vector<Edge> StorageEngine::get_next_active_edges(int u, long long t_current) {
    QueryEngine query(chunk_manager_, tw_directory_, vertex_index_);
    return query.get_next_active_edges(u, t_current);
}

void StorageEngine::get_graph_snapshot(
    long long t_start,
    long long t_end,
    std::function<void(const std::vector<Edge>&)> callback,
    const std::vector<int>* active_nodes,
    float density_threshold,
    size_t scan_buffer_size,
    bool enable_prefetch,
    bool verbose_profile,
    SnapshotProfile* profile_out) {
    QueryEngine query(chunk_manager_, tw_directory_, vertex_index_, num_vertices_);
    query.get_graph_snapshot(t_start, t_end, callback, active_nodes,
                              density_threshold, scan_buffer_size, enable_prefetch,
                              verbose_profile, profile_out);
}

const TimeWindowDirectory& StorageEngine::time_window_directory() const {
    return tw_directory_;
}

const VertexSparseIndex& StorageEngine::vertex_sparse_index() const {
    return vertex_index_;
}

int StorageEngine::total_chunks() const {
    return chunk_manager_.total_chunks();
}

ChunkManager& StorageEngine::chunk_manager() {
    return chunk_manager_;
}

void StorageEngine::seal_buffer_() {
    auto buffer_edges = buffer_pool_.extract_all_and_clear();
    if (buffer_edges.empty()) return;

    // Step 1: 按时间戳排序，修正缓冲区内的局部乱序
    std::sort(buffer_edges.begin(), buffer_edges.end(), [](const Edge& a, const Edge& b) {
        if (a.timestamp != b.timestamp) return a.timestamp < b.timestamp;
        if (a.src != b.src)             return a.src < b.src;
        return a.dst < b.dst;
    });

    long long t_start = buffer_edges.front().timestamp;
    long long t_end   = buffer_edges.back().timestamp;

    auto reorder_start = std::chrono::high_resolution_clock::now();

    // Step 2: 根据 reorder_mode 选择重排算法
    // 三种模式产生相同格式的 ordering[old_id] = new_position，-1 表示不在本窗口
    std::vector<int> ordering;
    switch (config_.reorder_mode) {
        case ReorderMode::NONE:
            // 无重排：所有节点保持原始 ID 顺序
            ordering.assign(num_vertices_, -1);
            {
                std::vector<bool> seen(num_vertices_, false);
                for (const auto& e : buffer_edges) {
                    if (e.src >= 0 && e.src < num_vertices_) seen[e.src] = true;
                }
                int pos = 0;
                for (int i = 0; i < num_vertices_; ++i) {
                    if (seen[i]) ordering[i] = pos++;
                }
            }
            break;

        case ReorderMode::BFS:
            ordering = BFS::compute_ordering(buffer_edges, num_vertices_);
            break;

        case ReorderMode::STATIC_BFDS:
            ordering = StaticBFDS::compute_ordering(buffer_edges, num_vertices_, t_start, false);
            break;

        case ReorderMode::CAUSAL_BFDS:
            ordering = CausalBFDS::compute_ordering(buffer_edges, num_vertices_, t_start, false);
            break;

        case ReorderMode::CAUSAL_BFDS_V2:
            // 无状态版本：每个窗口独立计算，不带跨窗口记忆
            ordering = CausalBFDS_V2::compute_ordering(buffer_edges, num_vertices_, t_start, config_.lambda, false, false);
            break;
 
        case ReorderMode::CAUSAL_BFDS_V2_PERSISTENT:
            // 跨窗口持久化版本：causal_v2_persistent_ 必须跨越多次
            // seal_buffer_() 调用存活，所以是 StorageEngine 的成员，
            // 惰性构造一次，之后每个窗口都复用同一个实例（内部状态
            // 在多次调用之间按 gamma 衰减+累积，不是每次重新 new）。
            if (!causal_v2_persistent_) {
                causal_v2_persistent_ = std::make_unique<CausalBFDS_V2>(
                    config_.lambda, config_.gamma,
                    /*use_local_sort=*/false,
                    /*enforce_temporal_constraint=*/false);
            }
            ordering = causal_v2_persistent_->compute_ordering_persistent(
                buffer_edges, num_vertices_, t_start);
            break;

        default:
            throw std::runtime_error("Unknown reorder mode!");
    }

    auto reorder_end = std::chrono::high_resolution_clock::now();
    total_reorder_time_us_ += std::chrono::duration_cast<std::chrono::microseconds>(reorder_end - reorder_start).count();

    // Step 3: 按节点分组
    std::vector<std::vector<Edge>> per_vertex(num_vertices_);
    for (const auto& edge : buffer_edges) {
        per_vertex[edge.src].push_back(edge);
    }

    // Step 4: 按重排后的顺序排列节点列表
    std::vector<int> vertices;
    vertices.reserve(num_vertices_);
    for (int u = 0; u < num_vertices_; ++u) {
        if (!per_vertex[u].empty()) vertices.push_back(u);
    }

    std::sort(vertices.begin(), vertices.end(), [&](int a, int b) {
        int oa = ordering[a];
        int ob = ordering[b];
        if (oa == -1 && ob == -1) return a < b;
        if (oa == -1) return false;
        if (ob == -1) return true;
        if (oa != ob) return oa < ob;
        return a < b;
    });

    // Step 5: 切分 Chunk（小节点不截断，大节点基于"读取次数不增加"智能装填）
    int start_chunk_id = chunk_manager_.total_chunks();
    std::vector<std::vector<Edge>> chunks;
    std::vector<std::pair<int, VertexWindowRecord>> records;

    std::vector<Edge> current_chunk;
    int current_size = 0;
    int chunk_index  = 0;
    const int C = config_.edges_per_chunk;

    for (int u : vertices) {
        const auto& edges = per_vertex[u];
        if (edges.empty()) continue;

        int total_e = static_cast<int>(edges.size());

        // 情况 A: 普通节点 (<= 4096)
        // 维持原则：小节点不跨块。当前块塞不下就换新块，整块存入
        if (total_e <= C) {
            if (!current_chunk.empty() && current_size + total_e > C) {
                chunks.push_back(std::move(current_chunk));
                current_chunk.clear();
                current_size = 0;
                ++chunk_index;
            }

            VertexWindowRecord record{};
            record.window_id  = next_window_id_;
            record.chunk_id   = start_chunk_id + chunk_index;
            record.offset     = current_size;
            record.edge_count = total_e;
            records.emplace_back(u, record);

            current_chunk.insert(current_chunk.end(), edges.begin(), edges.end());
            current_size += total_e;
        } 
        // 情况 B: 超大节点 (> 4096)
        else {
            if (!current_chunk.empty()) {
                int R = C - current_size; // 旧块剩余空间

                // 整数上取整计算两种方案的读取 Chunk 次数
                int reads_fresh = (total_e + C - 1) / C;
                int reads_fill  = 1 + ((total_e - R) + C - 1) / C;

                // 如果利用旧块会导致读取次数增加，果断提前封存旧块！
                if (reads_fill > reads_fresh) {
                    chunks.push_back(std::move(current_chunk));
                    current_chunk.clear();
                    current_size = 0;
                    ++chunk_index;
                }
            }

            // 开始分片写入（无论是利用了旧块还是新开，逻辑统一且平滑）
            int offset = 0;
            while (offset < total_e) {
                int space_left = C - current_size;
                int count = std::min(space_left, total_e - offset);

                VertexWindowRecord record{};
                record.window_id  = next_window_id_;
                record.chunk_id   = start_chunk_id + chunk_index;
                record.offset     = current_size;
                record.edge_count = count;
                records.emplace_back(u, record);

                current_chunk.insert(current_chunk.end(), 
                                     edges.begin() + offset, 
                                     edges.begin() + offset + count);
                current_size += count;
                offset += count;

                // 只要当前 chunk 满了就封存
                if (current_size == C) {
                    chunks.push_back(std::move(current_chunk));
                    current_chunk.clear();
                    current_size = 0;
                    ++chunk_index;
                }
            }
        }
    }

    if (!current_chunk.empty()) {
        chunks.push_back(std::move(current_chunk));
    }

    // Step 6: 写盘
    auto write_info = chunk_manager_.write_chunks(chunks, next_window_id_, t_start, t_end);

    // Step 7: 更新全局时间窗口目录
    TimeWindowMeta tw_meta{};
    tw_meta.window_id   = next_window_id_;
    tw_meta.t_start     = t_start;
    tw_meta.t_end       = t_end;
    tw_meta.start_chunk = write_info.first;
    tw_meta.chunk_count = write_info.second;
    tw_directory_.append(tw_meta);

    // Step 8: 更新节点稀疏索引
    for (const auto& entry : records) {
        vertex_index_.append(entry.first, entry.second);
    }

    ++next_window_id_;
}
