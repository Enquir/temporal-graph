#include "query/query_engine.h"

#include <mutex>
#include <atomic>
#include <chrono>
#include <thread>
#include <climits>
#include <iostream>
#include <algorithm>
#include <unordered_set>
#include <condition_variable>

QueryEngine::QueryEngine(ChunkManager& cm,
                         const TimeWindowDirectory& tw_dir,
                         const VertexSparseIndex& v_index,
                         int num_vertices)
    : chunk_manager_(cm), tw_directory_(tw_dir), vertex_index_(v_index),
      num_vertices_(num_vertices) {}

std::vector<Edge> QueryEngine::get_edges(int u, long long t_start, long long t_end) {
    std::vector<Edge> result;
    auto records = vertex_index_.query(u, t_start, t_end, tw_directory_);
    for (const auto& record : records) {
        // 必须走 raw 通道——record.offset 是 ingest 时写死的原始 DiskEdge 数组下标。
        // 如果改用 read_chunk()（已过滤删除边的 vector<Edge>），一旦该 chunk 里有边被
        // 逻辑删除，过滤后的 vector 长度会缩短，record.offset 就和实际下标错位，
        // 导致同 chunk 内后续所有节点的查询切到错误的边范围。
        const auto& raw = chunk_manager_.read_chunk_raw(record.chunk_id);
        int start = record.offset;
        int end   = record.offset + record.edge_count;
        if (end > static_cast<int>(raw.size())) {
            end = static_cast<int>(raw.size());
        }
        for (int i = start; i < end; ++i) {
            const auto& d = raw[i];
            if (d.is_deleted()) continue;
            if (d.timestamp() >= t_start && d.timestamp() < t_end) {
                result.push_back(Edge{d.src, d.dst, d.timestamp()});
            }
        }
    }

    std::sort(result.begin(), result.end(), [](const Edge& a, const Edge& b) {
        if (a.timestamp != b.timestamp) {
            return a.timestamp < b.timestamp;
        }
        if (a.src != b.src) {
            return a.src < b.src;
        }
        return a.dst < b.dst;
    });

    return result;
}

std::vector<int> QueryEngine::get_neighbors(int u, long long t_start, long long t_end) {
    auto edges = get_edges(u, t_start, t_end);
    std::unordered_set<int> unique;
    unique.reserve(edges.size());
    for (const auto& edge : edges) {
        unique.insert(edge.dst);
    }

    std::vector<int> neighbors(unique.begin(), unique.end());
    std::sort(neighbors.begin(), neighbors.end());
    return neighbors;
}

std::vector<Edge> QueryEngine::get_next_active_edges(int u, long long t_current) {
    std::vector<Edge> result;
    auto records = vertex_index_.query_after(u, t_current, tw_directory_);
    for (const auto& record : records) {
        // 同 get_edges：record.offset 是原始 DiskEdge 数组下标，必须走 raw 通道切片，
        // 不能用 read_chunk()（过滤后的 vector），否则有删除边时下标错位。
        const auto& raw = chunk_manager_.read_chunk_raw(record.chunk_id);
        int start = record.offset;
        int end   = record.offset + record.edge_count;
        if (end > static_cast<int>(raw.size())) {
            end = static_cast<int>(raw.size());
        }
        for (int i = start; i < end; ++i) {
            const auto& d = raw[i];
            if (d.is_deleted()) continue;
            if (d.timestamp() > t_current) {
                result.push_back(Edge{d.src, d.dst, d.timestamp()});
            }
        }
    }

    return result;
}

// 支持传入 t_max 进行时间窗口剪枝
std::vector<Edge> QueryEngine::get_next_active_edges_bounded(int u, long long t_current, long long t_max) {
    std::vector<Edge> result;
    
    // 核心剪枝：调用 vertex_index_.query(u, t_current, t_max)，
    // 底层会直接通过 tw_directory_ 过滤掉所有不在 [t_current, t_max) 范围内的窗口！
    const long long window_end = (t_max < LLONG_MAX) ? t_max + 1 : t_max;
    auto records = vertex_index_.query(u, t_current, window_end, tw_directory_);
    for (const auto& record : records) {
        const auto& raw = chunk_manager_.read_chunk_raw(record.chunk_id);
        int start = record.offset;
        int end   = record.offset + record.edge_count;
        if (end > static_cast<int>(raw.size())) {
            end = static_cast<int>(raw.size());
        }
        for (int i = start; i < end; ++i) {
            const auto& d = raw[i];
            if (d.is_deleted()) continue;
            // 严格大于当前跳时间戳，且小于等于上界
            if (d.timestamp() > t_current && d.timestamp() <= t_max) {
                result.push_back(Edge{d.src, d.dst, d.timestamp()});
            }
        }
    }

    return result;
}

void QueryEngine::get_graph_snapshot(
    long long t_start,
    long long t_end,
    std::function<void(const std::vector<Edge>&)> callback,
    const std::vector<int>* active_nodes,
    float density_threshold,
    size_t scan_buffer_size,
    bool enable_prefetch,
    bool verbose_profile,
    SnapshotProfile* profile_out,
    RoutingMode routing_mode,
    const CostModelConfig& cost_model_config,
    bool enable_chunk_header_filter) {

    chunk_manager_.notify_round_begin();
    
        if (scan_buffer_size == 0) {
        scan_buffer_size = 1;
    }

    // Step 1：目录定位 —— 拿到与 [t_start, t_end) 相交的 Time Window 列表。
    // 每个 window 自带物理上连续的 [start_chunk, start_chunk + chunk_count) 区间，
    // 不同 window 之间的 chunk 不保证物理相邻，所以下面的批次合并严格不跨 window 边界。
    auto windows = tw_directory_.query_windows(t_start, t_end);

    // Step 2：稀疏过滤（条件触发）
    // FIXED_THRESHOLD：只有同时满足 (a) 调用方提供了 active_nodes  (b) num_vertices_
    // 已知（>0）(c) active_nodes->size() / num_vertices_ < density_threshold 才会启用
    // 稀疏路径；否则一律走全量扫描——这也保证了 active_nodes == nullptr 时（验收标准1）
    // 与旧接口语义完全一致，只是从一次性返回变成了分批 callback。这条分支的代码
    // 原封不动，行为和升级前完全一致。
    // COST_MODEL：判断依据换成 Cr_ours/Cs_ours 动态比较，见下面对应分支的注释。
    bool use_sparse_filter = false;
    std::unordered_set<int> candidate_chunks;
    long long candidate_build_us = 0;
    bool alpha_short_circuited = false;   // 仅 COST_MODEL 下可能为 true
    bool routing_used_cost_model = false; // 仅 COST_MODEL 且未被 alpha 短路时为 true
    double cs_estimate_ms = 0.0;
    double cr_estimate_ms = 0.0;
    int64_t sseq_bytes = 0;
    int64_t sran_bytes = 0;

    //gemini修改
    std::unordered_set<int> active_nodes_set;
    const std::unordered_set<int>* active_nodes_ptr = nullptr;
    if (active_nodes != nullptr) {
        active_nodes_set.insert(active_nodes->begin(), active_nodes->end());
        active_nodes_ptr = &active_nodes_set;
    }
    //gemini修改结束

    // 把 candidate_chunks 按物理连续性分组成 (run_start, run_len) 列表，
    // 不跨 window 边界，单个 run 长度不超过 scan_buffer_size。
    // 这条分组规则被两处复用：
    //   1) COST_MODEL 分支用它估算 Sseq/Sran（Cr_ours 的输入）
    //   2) 下面 Step 3a 稀疏路径用它规划真正读取时的 I/O 批次
    // 两处必须用同一份实现，否则代价模型"预测"的批次形状和实际读取的批次
    // 形状对不上，Cr_ours 的估算就失去意义——这也是为什么它被定义成一个
    // 局部 lambda 而不是分别在两处各写一遍。
    auto group_candidate_runs = [&windows, &candidate_chunks, scan_buffer_size]()
            -> std::vector<std::pair<int, int>> {
        std::vector<std::pair<int, int>> runs;
        for (const auto& meta : windows) {
            const int chunk_begin = meta.start_chunk;
            const int chunk_end   = meta.start_chunk + meta.chunk_count;
            int cur = chunk_begin;
            while (cur < chunk_end) {
                if (candidate_chunks.find(cur) == candidate_chunks.end()) {
                    ++cur;
                    continue;
                }
                int run_start = cur;
                int run_len = 0;
                while (cur < chunk_end &&
                       candidate_chunks.find(cur) != candidate_chunks.end() &&
                       run_len < static_cast<int>(scan_buffer_size)) {
                    ++cur;
                    ++run_len;
                }
                runs.emplace_back(run_start, run_len);
            }
        }
        return runs;
    };

    if (active_nodes != nullptr && num_vertices_ > 0) {
        float density = static_cast<float>(active_nodes->size()) /
                         static_cast<float>(num_vertices_);

        if (routing_mode == RoutingMode::FIXED_THRESHOLD) {
            // 原有行为，逐字保留，不做任何改动。
            if (density < density_threshold) {
                use_sparse_filter = true;
                candidate_chunks.reserve(active_nodes->size() * 2);
                auto cb0 = std::chrono::high_resolution_clock::now();
                for (int u : *active_nodes) {
                    auto records = vertex_index_.query(u, t_start, t_end, tw_directory_);
                    for (const auto& record : records) {
                        candidate_chunks.insert(record.chunk_id);
                    }
                }
                auto cb1 = std::chrono::high_resolution_clock::now();
                candidate_build_us = std::chrono::duration_cast<std::chrono::microseconds>(cb1 - cb0).count();
            }
        } else {
            // RoutingMode::COST_MODEL
            if (density > cost_model_config.alpha) {
                // 廉价短路：活跃节点占比明显偏高，几乎注定全量更划算，直接判全量，
                // 不去碰 VertexSparseIndex——省掉遍历 active_nodes 逐个查索引的开销，
                // 这部分开销在这类"显然该走全量"的轮次里纯粹是浪费。
                // 参考 HUS-Graph（TPDS'20）3.7 节的做法（该文献把这个阈值经验设成
                // 全部顶点的 5%，具体数值以自己的实测为准，不能照搬）。
                use_sparse_filter = false;
                alpha_short_circuited = true;
            } else {
                // 落在"不确定区间"，才值得真正跑一次 Cr_ours vs Cs_ours 的精细比较。
                routing_used_cost_model = true;
                candidate_chunks.reserve(active_nodes->size() * 2);
                auto cb0 = std::chrono::high_resolution_clock::now();
                for (int u : *active_nodes) {
                    auto records = vertex_index_.query(u, t_start, t_end, tw_directory_);
                    for (const auto& record : records) {
                        candidate_chunks.insert(record.chunk_id);
                    }
                }
                auto cb1 = std::chrono::high_resolution_clock::now();
                candidate_build_us = std::chrono::duration_cast<std::chrono::microseconds>(cb1 - cb0).count();

                // Cs_ours：全量路径预估耗时 = 该查询命中的所有 window 的总字节数 / Bsr。
                // 只保留边 I/O 项，不含顶点值读写——本系统 Q3 不持久化顶点状态
                // （调用方自己在内存里维护 PageRank/K-core 之类的 score 数组），
                // 这是相对 GraphSD（ICPP'22 4.1节）原始公式的刻意简化。
                int64_t total_window_bytes = 0;
                for (const auto& meta : windows) {
                    total_window_bytes +=
                        chunk_manager_.total_bytes_in_range(meta.start_chunk, meta.chunk_count);
                }
                const double bsr_bytes_per_ms =
                    static_cast<double>(cost_model_config.seq_bandwidth_mbps) * 1024.0 * 1024.0 / 1000.0;
                const double brr_bytes_per_ms =
                    static_cast<double>(cost_model_config.rand_bandwidth_mbps) * 1024.0 * 1024.0 / 1000.0;
                cs_estimate_ms = (bsr_bytes_per_ms > 0.0)
                    ? static_cast<double>(total_window_bytes) / bsr_bytes_per_ms
                    : 0.0;

                // Cr_ours：稀疏路径预估耗时 = Sran/Brr + Sseq/Bsr + candidate_build_time。
                // 长度>=2 的连续 run 归入 Sseq（可顺序读），孤立单个 chunk 归入 Sran
                // （只能随机读）；candidate_build_time 直接用上面刚测出来的
                // candidate_build_us，不再像 GraphSD 原文那样对索引读取开销单独建模
                // ——这里是实测，比建模更准。
                for (const auto& run : group_candidate_runs()) {
                    int64_t run_bytes = chunk_manager_.total_bytes_in_range(run.first, run.second);
                    if (run.second >= 2) {
                        sseq_bytes += run_bytes;
                    } else {
                        sran_bytes += run_bytes;
                    }
                }

                const double candidate_build_ms = candidate_build_us / 1000.0;
                cr_estimate_ms =
                    (brr_bytes_per_ms > 0.0 ? static_cast<double>(sran_bytes) / brr_bytes_per_ms : 0.0) +
                    (bsr_bytes_per_ms > 0.0 ? static_cast<double>(sseq_bytes) / bsr_bytes_per_ms : 0.0) +
                    candidate_build_ms;

                use_sparse_filter = (cr_estimate_ms <= cs_estimate_ms);
            }
        }
    }

    if (profile_out) {
        profile_out->used_sparse_filter = use_sparse_filter;
        profile_out->candidate_chunk_count = candidate_chunks.size();
        profile_out->candidate_build_us = candidate_build_us;
        profile_out->routing_used_cost_model = routing_used_cost_model;
        profile_out->alpha_short_circuited = alpha_short_circuited;
        profile_out->cs_estimate_ms = cs_estimate_ms;
        profile_out->cr_estimate_ms = cr_estimate_ms;
        profile_out->sseq_bytes = sseq_bytes;
        profile_out->sran_bytes = sran_bytes;
    }

    // Step 3a：规划批次序列（只决定每一批读哪些 chunk，不做任何 I/O）。
    // 全量扫描和稀疏过滤共用同一套"合并连续 chunk、长度受 scan_buffer_size 限制、
    // 不跨 window 边界"的规则，唯一区别是稀疏路径会跳过不在候选集里的 chunk。
    std::vector<std::pair<int, int>> batches;  // (start_chunk, count)

    if (!use_sparse_filter) {
        if (enable_chunk_header_filter) {
            // 新增分支：全量扫描也先用每个 chunk 头部的真实
            // [t_min, t_max) 跟查询区间做一次内存里的重叠判断，
            // 完全没有交集的 chunk 直接不进入待读批次。
            // 复用跟稀疏路径完全相同的连续分组规则
            // （group_candidate_runs 在函数上方已经定义好了），
            // 只是这里的 candidate_chunks 来自 header 时间范围命中，
            // 不是来自顶点索引查找。
            candidate_chunks.clear();
            for (const auto& meta : windows) {
                const int chunk_begin = meta.start_chunk;
                const int chunk_end   = meta.start_chunk + meta.chunk_count;
                for (int cid = chunk_begin; cid < chunk_end; ++cid) {
                    ChunkHeader hdr = chunk_manager_.read_header(cid);
                    if (hdr.t_min < t_end && hdr.t_max >= t_start) {
                        candidate_chunks.insert(cid);
                    }
                }
            }
            batches = group_candidate_runs();
        } else {
            for (const auto& meta : windows) {
                const int chunk_begin = meta.start_chunk;
                const int chunk_end   = meta.start_chunk + meta.chunk_count;
                int cur = chunk_begin;
                while (cur < chunk_end) {
                    int count = static_cast<int>(
                        std::min<long long>(static_cast<long long>(scan_buffer_size),
                                             chunk_end - cur));
                    batches.emplace_back(cur, count);
                    cur += count;
                }
            }
        }
    } else {
        // 和上面 COST_MODEL 分支估算 Sseq/Sran 时用的是同一个 group_candidate_runs，
        // 保证"代价模型预测的批次形状"和"实际读取的批次形状"严格一致
        // （FIXED_THRESHOLD 模式下这里的分组结果和升级前逐字等价，只是从内联
        // 循环换成了函数调用）。
        batches = group_candidate_runs();
    }

    if (batches.empty()) {
        return;
    }

    // read_total_us 会被 enable_prefetch=true 分支里的后台线程和主线程
    // （第一批同步读取时）分别写入，声明成 atomic 避免争论"这里到底有没有
    // 数据竞争"——虽然在当前单槽握手结构下可以论证不需要（每次写入都发生在
    // 某一侧独占执行 read_batch 期间，读侧只在拿到 mutex 之后才会去读这个值，
    // mutex 的加锁/解锁本身构成同步点），但用 atomic 换来的心智负担降低，
    // 比省下来的那点开销更值。
    std::atomic<long long> read_total_us{0};

    // Step 3b + Step 4：批次读取 + 立即释放。
    //
    // 安全前提（调用方必须遵守）：
    //   1. callback 内部不得调用本 QueryEngine/StorageEngine 暴露的任何方法
    //      （即不得在处理一批数据时又去查 chunk_manager_/vertex_index_/tw_directory_）。
    //   2. 调用方不得在本次 get_graph_snapshot 执行期间，对同一个 StorageEngine 实例
    //      并发调用 ingest()/flush()/mark_edge_deleted()。
    //   当前代码库下这两条天然成立：CLI 的 ingest 阶段与 query 阶段严格串行；
    //   mark_edge_deleted 目前未实现（直接 throw），不存在并发删除的可能。
/*    auto read_batch = [this, t_start, t_end, &read_total_us](int start_chunk, int count) -> std::vector<Edge> {
        auto t0 = std::chrono::high_resolution_clock::now();

        auto raw = chunk_manager_.read_chunks_sequential(start_chunk, count);
        std::vector<Edge> filtered;
        filtered.reserve(raw.size());
        for (const auto& edge : raw) {
            if (edge.timestamp >= t_start && edge.timestamp < t_end) {
                filtered.push_back(edge);
            }
        }

        auto t1 = std::chrono::high_resolution_clock::now();
        read_total_us += std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
        return filtered;
    };
*/
    //gemini修改
    auto read_batch = [this, t_start, t_end, active_nodes_ptr, &read_total_us](int start_chunk, int count) -> std::vector<Edge> {
        auto t0 = std::chrono::high_resolution_clock::now();

        // 直接把 t_start, t_end, active_nodes_ptr 传给底层，
        // 底层内部会做时间过滤并触发 cache_policy_->on_active_stats
        auto filtered = chunk_manager_.read_chunks_sequential(
            start_chunk, count, t_start, t_end, active_nodes_ptr);

        auto t1 = std::chrono::high_resolution_clock::now();
        read_total_us += std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
        return filtered;
    };
    //gemini修改结束

    // ------------------------------------------------------------
    // enable_prefetch=false：Ablation 分支，严格串行。
    //
    // 读完这批 -> callback 处理这批 -> 再读下一批，不起后台线程，
    // 不与"处理"重叠。与下面 enable_prefetch=true 分支共用同一个
    // batches 划分（scan_buffer_size 的合并读效果两边完全一致），
    // 唯一区别就是这里没有后台预取。
    // ------------------------------------------------------------
    if (!enable_prefetch) {
        long long callback_total_us = 0;
        for (const auto& b : batches) {
            std::vector<Edge> batch = read_batch(b.first, b.second);
            if (!batch.empty()) {
                auto c0 = std::chrono::high_resolution_clock::now();
                callback(batch);
                auto c1 = std::chrono::high_resolution_clock::now();
                callback_total_us += std::chrono::duration_cast<std::chrono::microseconds>(c1 - c0).count();
            }
            // 显式释放，行为上与下面双缓冲分支的 clear()+shrink_to_fit()
            // 保持一致，避免 batch 生命周期跨到下一次循环迭代造成峰值内存不可比。
            batch.clear();
            batch.shrink_to_fit();
        }
        if (verbose_profile) {
            std::cout << "\n[Profile Analysis: enable_prefetch=false]\n";
            if (use_sparse_filter) {
                std::cout << "  -> Candidate-Build Time (Index Lookup)   : "
                          << candidate_build_us / 1000.0 << " ms\n";
            }
            std::cout << "  -> read_batch() Total Time (I/O + Memory): "
                      << read_total_us.load() / 1000.0 << " ms\n"
                      << "  -> callback() Total Time (CPU Math)      : "
                      << callback_total_us / 1000.0 << " ms\n"
                      << "  (严格串行，没有独立的 wait 概念——read/callback 已经是完整的总耗时分解)\n";
        }
        if (profile_out) {
            profile_out->read_total_us = read_total_us.load();
            profile_out->callback_total_us = callback_total_us;
        }
        return;
    }

    // ------------------------------------------------------------
    // enable_prefetch=true：常驻后台线程 + 单槽双缓冲。
    //
    // [2026-07 修订] 早期版本每个 batch 调一次 std::async，实测 ~29 次线程
    // 创建/销毁的固定开销本身有几百毫秒量级（Linux 上 pthread_create +
    // std::future/std::promise 内部的堆分配 + 锁不是免费的），在 callback
    // 计算量小的场景下会完全吃掉甚至反超双缓冲省下来的 I/O 等待时间。这里
    // 改成整个扫描过程只创建一次后台线程，用 condition_variable 做单槽
    // 生产者-消费者同步：前台线程通过 request_prefetch() 交出下一批的
    // (start_chunk, count)，后台线程读完后通过 cv_ready 通知，前台线程通过
    // wait_prefetch() 取回结果。
    //
    // 异常安全：原来用 std::future 时，read_batch 内部抛出的异常会被 future
    // 自动捕获、在 .get() 时重新抛出。手写的线程+条件变量方案不会自动做这件
    // 事——如果不处理，后台线程里抛出的异常会导致 std::terminate 直接崩溃
    // 整个进程。这里用 std::exception_ptr 手动接住，在前台线程调用
    // wait_prefetch() 时重新抛出，行为与原来的 future 版本保持一致。
    // WorkerGuard 保证无论函数从哪条路径退出（正常返回，或者
    // wait_prefetch() 重新抛出异常），后台线程都会被正确喊停并 join，
    // 不会留下一个还 joinable 的 std::thread 导致析构时 std::terminate。
    // ------------------------------------------------------------

    std::mutex mtx;
    std::condition_variable cv_request;  // 前台 -> 后台：有新的预取请求
    std::condition_variable cv_ready;    // 后台 -> 前台：预取结果就绪
    bool has_request = false;
    bool has_result  = false;
    bool stop_worker = false;
    int req_start = 0, req_count = 0;
    std::vector<Edge> prefetched;
    std::exception_ptr worker_exception = nullptr;

    long long callback_total_us = 0;
    long long wait_total_us = 0;

    std::thread worker([&]() {
        std::unique_lock<std::mutex> lock(mtx);
        while (true) {
            cv_request.wait(lock, [&] { return has_request || stop_worker; });
            if (stop_worker) break;

            int s = req_start, c = req_count;
            has_request = false;
            lock.unlock();  // 真正的读取在锁外做，不阻塞前台后续排队请求

            std::vector<Edge> result;
            std::exception_ptr local_exc = nullptr;
            try {
                result = read_batch(s, c);
            } catch (...) {
                local_exc = std::current_exception();
            }

            lock.lock();
            prefetched = std::move(result);
            worker_exception = local_exc;
            has_result = true;
            cv_ready.notify_one();
        }
    });

    struct WorkerGuard {
        std::thread& t;
        std::mutex& m;
        std::condition_variable& cv;
        bool& stop_flag;
        ~WorkerGuard() {
            {
                std::lock_guard<std::mutex> lock(m);
                stop_flag = true;
            }
            cv.notify_one();
            if (t.joinable()) t.join();
        }
    } guard{worker, mtx, cv_request, stop_worker};

    auto request_prefetch = [&](int s, int c) {
        std::lock_guard<std::mutex> lock(mtx);
        req_start = s;
        req_count = c;
        has_request = true;
        cv_request.notify_one();
    };

    auto wait_prefetch = [&]() -> std::vector<Edge> {
        auto w0 = std::chrono::high_resolution_clock::now();
        std::unique_lock<std::mutex> lock(mtx);
        cv_ready.wait(lock, [&] { return has_result; });
        has_result = false;
        auto w1 = std::chrono::high_resolution_clock::now();
        wait_total_us += std::chrono::duration_cast<std::chrono::microseconds>(w1 - w0).count();

        if (worker_exception) {
            auto exc = worker_exception;
            worker_exception = nullptr;
            std::rethrow_exception(exc);
        }
        return std::move(prefetched);
    };

    auto call_callback = [&](std::vector<Edge>& batch) {
        auto c0 = std::chrono::high_resolution_clock::now();
        callback(batch);
        auto c1 = std::chrono::high_resolution_clock::now();
        callback_total_us += std::chrono::duration_cast<std::chrono::microseconds>(c1 - c0).count();
    };

    // 先同步读入第一批（此时后台线程刚启动，还在等第一个请求，没有"上一批"可供并行处理）。
    std::vector<Edge> current = read_batch(batches[0].first, batches[0].second);

    for (size_t i = 1; i < batches.size(); ++i) {
        // 后台预取第 i 批，前台同时处理第 i-1 批（current）。
        request_prefetch(batches[i].first, batches[i].second);

        if (!current.empty()) {
            call_callback(current);
        }
        current.clear();
        current.shrink_to_fit();  // 立即释放上一批占用的内存，不等到被覆盖

        current = wait_prefetch();  // 等待预取完成；若后台线程抛过异常，这里会重新抛出
    }

    // 处理最后一批
    if (!current.empty()) {
        call_callback(current);
    }

    if (verbose_profile) {
        std::cout << "\n[Profile Analysis: enable_prefetch=true]\n";
        if (use_sparse_filter) {
            std::cout << "  -> Candidate-Build Time (Index Lookup)   : "
                      << candidate_build_us / 1000.0 << " ms\n";
        }
        std::cout << "  -> read_batch() Total Time (I/O + Memory): "
                  << read_total_us.load() / 1000.0 << " ms\n"
                  << "  -> callback() Total Time (CPU Math)      : "
                  << callback_total_us / 1000.0 << " ms\n"
                  << "  -> Main Thread Wait Time                 : "
                  << wait_total_us / 1000.0 << " ms\n";
    }
    // WorkerGuard 在这里（函数返回前）析构，负责喊停并 join 后台线程。
    if (profile_out) {
        profile_out->read_total_us = read_total_us.load();
        profile_out->callback_total_us = callback_total_us;
        profile_out->wait_total_us = wait_total_us;
    }
}