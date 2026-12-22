#include <chrono>
#include <random>
#include <string>
#include <vector>
#include <memory>
#include <sstream>
#include <fstream>
#include <iostream>
#include <algorithm>
#include <filesystem>
#include <unordered_map>
#include <unordered_set>
#include <cstdlib>
#include <climits>

#include "graph/temporal_graph.h"
#include "index/time_window_directory.h"
#include "index/vertex_sparse_index.h"
#include "query/query_engine.h"
#include "storage/chunk_manager.h"
#include "storage/storage_engine.h"
#include "storage/storage_meta.h"
#include "storage/memory_buffer_pool.h"
#include "cache/cache_policy.h"
#include "cache/lru_policy.h"
#include "cache/fifo_policy.h"
#include "cache/tac_policy.h"
#include "cache/aep_policy.h"
#include "cache/chunkgraph_policy.h"
#include "workloads/q3_algorithm.h"
#include "workloads/pagerank_online.h"
#include "workloads/sssp_online.h"

namespace {

// ============================================================
// 参数解析
// ============================================================

class ArgParser {
public:
    ArgParser(int argc, char** argv) {
        for (int i = 0; i < argc; ++i) {
            std::string key = argv[i];
            if (key.rfind("--", 0) == 0) {
                if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
                    kv_[key] = argv[i + 1];
                    ++i;
                } else {
                    flags_.insert(key);
                }
            }
        }
    }

    bool has(const std::string& key) const {
        return flags_.count(key) > 0 || kv_.count(key) > 0;
    }

    std::string get(const std::string& key, const std::string& def = "") const {
        auto it = kv_.find(key);
        return (it == kv_.end()) ? def : it->second;
    }

    int get_int(const std::string& key, int def) const {
        auto it = kv_.find(key);
        return (it == kv_.end()) ? def : std::stoi(it->second);
    }

    long long get_ll(const std::string& key, long long def) const {
        auto it = kv_.find(key);
        return (it == kv_.end()) ? def : std::stoll(it->second);
    }

private:
    std::unordered_map<std::string, std::string> kv_;
    std::unordered_set<std::string> flags_;
};

// ============================================================
// 工具函数
// ============================================================

void print_usage() {
    std::cout <<
        "Usage:\n"
        "  temporal_storage ingest\n"
        "      --data <path> --buffer-size <n> --chunk-size <n>\n"
        "      --cache-size <n> --buffer-mode <array|skiplist|hybrid>\n"
        "      --segment-size <n> --storage-dir <dir>\n"
        "      --reorder <none|bfs|static_bfds|causal_bfds|causal_bfds_v2|causal_bfds_v2_persistent>   (default: causal_bfds)\n"
        "      --lambda <n>              (default: 3.0 for causal_bfds_v2)\n\n"
        "  temporal_storage query\n"
        "      --storage-dir <dir> --mode <edges|neighbors|next|snapshot>\n"
        "      --cache-size <n> [--vertex <id>] [--t-start <ts>] [--t-end <ts>]\n"
        "      [--t-current <ts>]\n\n"
        "  temporal_storage test-delete\n"
        "      --data <path> --storage-dir <dir>\n"
        "      [--src <id>] [--dst <id>] [--ts <timestamp>]\n"
        "      手动验证 mark_edge_deleted：默认删除数据集第一条边，\n"
        "      依次检查 (1) 删除后立即查询是否消失 (2) flush+重启后是否依然消失\n"
        "      (3) 删除不存在的边是否安全返回 false\n\n"
        "  temporal_storage benchmark\n"
        "      --data <path> --buffer-size <n> --chunk-size <n>\n"
        "      --cache-size <n> --buffer-mode <array|skiplist|hybrid>\n"
        "      --segment-size <n> --storage-dir <dir>\n"
        "      --reorder <none|bfs|static_bfds|causal_bfds|causal_bfds_v2|causal_bfds_v2_persistent>\n"
        "      --lambda <n>              (default: 3.0 for causal_bfds_v2)\n"
        "      --gamma <n>               (default: 0.5 for causal_bfds_v2_persistent)\n"
        "      --num-queries <n> --seed <n>\n"
        "      --output <csv_path>   (default: results/benchmark.csv)\n\n"
        "  temporal_storage benchmark-snapshot\n"
        "      --storage-dir <dir> --cache-size <n>\n"
        "      --t-start <ts> --t-end <ts>\n"
        "      [--active-nodes-file <path>]   (不传则 active_nodes=nullptr，无条件全量扫描)\n"
        "      [--density-threshold <f>]      (default: 0.3；仅 routing-mode=fixed_threshold 时生效；\n"
        "                                       传 1.5 强制稀疏路径，0.0 强制全量路径)\n"
        "      [--routing-mode <fixed_threshold|cost_model>]  (default: fixed_threshold，向后兼容)\n"
        "      [--seq-bandwidth <MB/s>]       (default: 500；即 Bsr，仅 cost_model 模式生效，\n"
        "                                       建议用 measure_bandwidth.sh 实测)\n"
        "      [--rand-bandwidth <MB/s>]      (default: 50；即 Brr，仅 cost_model 模式生效)\n"
        "      [--cost-model-alpha <f>]       (default: 0.05；活跃节点占比超过它直接判全量，\n"
        "                                       跳过 candidate_chunks 构建，仅 cost_model 模式生效)\n"
        "      [--scan-buffer-size <n>] [--label <str>]\n"
        "      [--enable-prefetch <0|1>]      (default: 1；0 = 关闭双缓冲预取，严格串行读+处理)\n"
        "      [--work-per-edge <n>]          (default: 0；callback 里每条边做 n 次乘加模拟处理成本)\n"
        "      --output <csv_path>   (default: results/q3_active_nodes.csv，追加写)\n"
        "      实验(b) active_nodes 泛化性 + density_threshold 定位、\n"
        "      实验(a) 双缓冲预取 ablation 共用命令：单次调用测一次\n"
        "      get_graph_snapshot 的 chunk_reads/bytes_read/elapsed_us，供 Python 端\n"
        "      在不同布局/轮次/参数组合上反复调用汇总分析。\n"
        "  temporal_storage benchmark-snapshot-multiround\n"
        "      --storage-dir <dir> --cache-size <n>\n"
        "      --t-start <ts> --t-end <ts>\n"
        "      --active-nodes-dir <dir> --num-rounds <n>\n"
        "      [--density-threshold <f>] [--scan-buffer-size <n>]\n"
        "      [--routing-mode <fixed_threshold|cost_model>] [--seq-bandwidth <MB/s>]\n"
        "      [--rand-bandwidth <MB/s>] [--cost-model-alpha <f>]   (同 benchmark-snapshot)\n"
        "      [--enable-prefetch <0|1>] [--label <str>]\n"
        "      --output <csv_path>   (default: results/q3_multiround.csv，追加写)\n"
        "      ChunkManager 跨轮次持久化，验证/度量缓存复用效果，是 TAC 消融实验的驱动入口。\n"
        "      active_nodes 从 <dir>/round_0.txt ... round_{n-1}.txt 顺序读取。\n\n"
        "  temporal_storage export-edges\n"
        "      --storage-dir <dir> [--cache-size <n>]\n"
        "      --t-start <ts> --t-end <ts> --output <path>\n"
        "      把 [t_start, t_end) 内的全图边（内部 ID）导出成纯文本 'src dst ts'，\n"
        "      供 gen_real_active_nodes.py 离线生成真实 PageRank/K-core 的 round_*.txt。\n\n";
}

// 离线计算 Chunk 结构热度 Hs(C) 并保存
void save_chunk_structural_hotness(
    const std::string& storage_dir,
    const TemporalGraph& graph,
    const VertexSparseIndex& v_index,
    int total_chunks)
{
    auto hs_map = ChunkGraphPolicy::compute_structural_hotness(graph, v_index, total_chunks);
    std::string path = (std::filesystem::path(storage_dir) / "index" / "chunk_structural_hotness.bin").string();
    ChunkGraphPolicy::save_structural_hotness(hs_map, total_chunks, path);
    std::cout << "[ChunkGraph] Structural hotness index saved: " << total_chunks << " chunks.\n";
}

// 运行时加载 Chunk 结构热度 Hs(C)
std::unordered_map<int, double> load_chunk_structural_hotness(
    const std::string& storage_dir,
    int total_chunks)
{
    std::string path = (std::filesystem::path(storage_dir) / "index" / "chunk_structural_hotness.bin").string();
    return ChunkGraphPolicy::load_structural_hotness(path, total_chunks);
}

BufferMode parse_buffer_mode(const std::string& value) {
    if (value == "array" || value == "pure_array")       return BufferMode::PURE_ARRAY;
    if (value == "skiplist" || value == "pure_skiplist") return BufferMode::PURE_SKIPLIST;
    return BufferMode::HYBRID_MEMGRAPH;
}

ReorderMode parse_reorder_mode(const std::string& value) {
    if (value == "none")         return ReorderMode::NONE;
    if (value == "bfs")          return ReorderMode::BFS;
    if (value == "static_bfds")  return ReorderMode::STATIC_BFDS;
    if (value == "causal_bfds_v2") return ReorderMode::CAUSAL_BFDS_V2;
    if (value == "causal_bfds_v2_persistent") return ReorderMode::CAUSAL_BFDS_V2_PERSISTENT;
    return ReorderMode::CAUSAL_BFDS;  // 默认
}

// Q3 路由模式：fixed_threshold（默认，向后兼容）| cost_model（新实现）
RoutingMode parse_routing_mode(const std::string& value) {
    if (value == "cost_model") return RoutingMode::COST_MODEL;
    return RoutingMode::FIXED_THRESHOLD;
}

// 从 CLI 参数构造 COST_MODEL 用的 CostModelConfig。
// --seq-bandwidth / --rand-bandwidth 单位 MB/s，对应 Bsr / Brr，
// 来自 measure_bandwidth.sh 或其他方式对目标存储介质的实测；
// --cost-model-alpha 是短路密度阈值，默认 0.05（5%），参考
// HUS-Graph（TPDS'20）3.7 节的经验值，具体数值建议用自己的实测数据校准。
// routing_mode == FIXED_THRESHOLD 时这几个参数不生效，不影响任何行为。
CostModelConfig make_cost_model_config(const ArgParser& args) {
    CostModelConfig cfg;
    cfg.seq_bandwidth_mbps  = static_cast<float>(std::stod(args.get("--seq-bandwidth", "3000")));
    cfg.rand_bandwidth_mbps = static_cast<float>(std::stod(args.get("--rand-bandwidth", "100")));
    cfg.alpha               = static_cast<float>(std::stod(args.get("--cost-model-alpha", "0.05")));
    return cfg;
}

std::string index_path(const std::string& storage_dir, const std::string& file) {
    return (std::filesystem::path(storage_dir) / "index" / file).string();
}

StorageConfig make_config(const ArgParser& args) {
    StorageConfig config;
    config.buffer_capacity = args.get_int("--buffer-size", 1000000);
    config.storage_dir     = args.get("--storage-dir", "storage_files");
    config.edges_per_chunk = args.get_int("--chunk-size", ChunkManager::DEFAULT_EDGES_PER_CHUNK);
    config.cache_size      = args.get_int("--cache-size", 32);
    config.buffer_mode     = parse_buffer_mode(args.get("--buffer-mode", "hybrid"));
    config.segment_size    = args.get_int("--segment-size", 16);
    config.reorder_mode    = parse_reorder_mode(args.get("--reorder", "causal_bfds"));
    config.lambda          = std::stod(args.get("--lambda", "0.1"));
    config.gamma           = std::stod(args.get("--gamma", "0"));
    return config;
}

// ============================================================
// ingest 模式
// ============================================================

void run_ingest(const ArgParser& args) {
    std::string data_path = args.get("--data");
    if (data_path.empty()) { std::cerr << "Missing --data\n"; return; }

    TemporalGraph graph;
    graph.load_from_file(data_path);

    std::cout << "Vertices: "    << graph.num_vertices() << "\n";
    std::cout << "Edges: "       << graph.get_all_edges().size() << "\n";
    std::cout << "Time range: [" << graph.min_timestamp()
              << ", "            << graph.max_timestamp() << "]\n";

    StorageConfig config = make_config(args);

    std::string reorder_str = args.get("--reorder", "causal_bfds");
    std::cout << "Reorder mode: " << reorder_str << "\n";

    StorageEngine engine(config, graph.num_vertices());
    engine.ingest(graph.get_all_edges());
    engine.flush();

    std::filesystem::path index_dir = std::filesystem::path(config.storage_dir) / "index";
    std::filesystem::create_directories(index_dir);
    graph.save_id_map((index_dir / "id_map.bin").string());
    save_chunk_structural_hotness(config.storage_dir, graph, engine.vertex_sparse_index(), engine.total_chunks());

    std::cout << "Pure Reorder Algorithm Time: " << engine.get_reorder_time_ms() << " ms\n";
    std::cout << "Time windows: " << engine.time_window_directory().size() << "\n";
    std::cout << "Total chunks: " << engine.total_chunks() << "\n";
    std::cout << "Index records: " << engine.vertex_sparse_index().total_records() << "\n";
}


inline bool parse_edge_line(const std::string& line, long long& src, long long& dst, long long& ts) {
    if (line.empty() || line[0] == '#') return false;
    const char* p = line.c_str();
    char* end = nullptr;
    src = std::strtoll(p, &end, 10);
    if (end == p) return false;
    p = end;
    dst = std::strtoll(p, &end, 10);
    if (end == p) return false;
    p = end;
    ts = std::strtoll(p, &end, 10);
    if (end == p) return false;
    return true;
}

void run_ingest_stream(const ArgParser& args) {
    std::string data_path = args.get("--data");
    if (data_path.empty()) { std::cerr << "Missing --data\n"; return; }
    size_t stream_batch_size = static_cast<size_t>(std::max(1, args.get_int("--stream-batch-size", 500000)));

    std::ifstream in(data_path);
    if (!in) {
        std::cerr << "Failed to open data file: " << data_path << "\n";
        return;
    }

    // Pass 1: 流式构建 id_map、统计全局入度/出度与时间范围
    std::unordered_map<long long, int> id_map;
    std::vector<long long> new_to_old;
    std::vector<int> indeg;
    std::vector<int> outdeg;
    long long total_edges = 0;
    long long min_ts = LLONG_MAX;
    long long max_ts = LLONG_MIN;

    std::string line;
    long long src_raw = 0, dst_raw = 0, ts = 0;
    while (std::getline(in, line)) {
        if (!parse_edge_line(line, src_raw, dst_raw, ts)) continue;

        auto it_src = id_map.find(src_raw);
        if (it_src == id_map.end()) {
            int id = static_cast<int>(new_to_old.size());
            it_src = id_map.emplace(src_raw, id).first;
            new_to_old.push_back(src_raw);
            indeg.push_back(0);
            outdeg.push_back(0);
        }
        auto it_dst = id_map.find(dst_raw);
        if (it_dst == id_map.end()) {
            int id = static_cast<int>(new_to_old.size());
            it_dst = id_map.emplace(dst_raw, id).first;
            new_to_old.push_back(dst_raw);
            indeg.push_back(0);
            outdeg.push_back(0);
        }

        ++outdeg[it_src->second];
        ++indeg[it_dst->second];
        if (ts < min_ts) min_ts = ts;
        if (ts > max_ts) max_ts = ts;
        ++total_edges;
    }

    int num_vertices = static_cast<int>(new_to_old.size());
    if (total_edges == 0) {
        min_ts = 0;
        max_ts = 0;
    }

    std::cout << "Vertices: "    << num_vertices << "\n";
    std::cout << "Edges: "       << total_edges << "\n";
    std::cout << "Time range: [" << min_ts << ", " << max_ts << "]\n";

    StorageConfig config = make_config(args);
    std::cout << "Reorder mode: " << args.get("--reorder", "causal_bfds") << " (stream)\n";

    // Pass 2: 分批流式喂入 StorageEngine（要求输入文件已按时间外排序）
    StorageEngine engine(config, num_vertices);
    in.clear();
    in.seekg(0, std::ios::beg);

    std::vector<Edge> batch;
    batch.reserve(stream_batch_size);
    while (std::getline(in, line)) {
        if (!parse_edge_line(line, src_raw, dst_raw, ts)) continue;
        batch.push_back({id_map[src_raw], id_map[dst_raw], ts});
        if (batch.size() >= stream_batch_size) {
            engine.ingest(batch);
            batch.clear();
        }
    }
    if (!batch.empty()) {
        engine.ingest(batch);
        batch.clear();
    }
    engine.flush();

    // 释放 id_map 哈希表内存（保留 new_to_old 写 id_map.bin）
    { std::unordered_map<long long, int>().swap(id_map); }

    std::filesystem::path index_dir = std::filesystem::path(config.storage_dir) / "index";
    std::filesystem::create_directories(index_dir);
    {
        std::ofstream id_out((index_dir / "id_map.bin").string(), std::ios::binary | std::ios::trunc);
        if (!id_out) {
            throw std::runtime_error("Failed to write: " + (index_dir / "id_map.bin").string());
        }
        int32_t count = static_cast<int32_t>(new_to_old.size());
        id_out.write(reinterpret_cast<const char*>(&count), sizeof(int32_t));
        for (long long raw_id : new_to_old) {
            int64_t value = static_cast<int64_t>(raw_id);
            id_out.write(reinterpret_cast<const char*>(&value), sizeof(int64_t));
        }
    }

    auto hs_map = ChunkGraphPolicy::compute_structural_hotness(
        indeg, outdeg, engine.vertex_sparse_index(), engine.total_chunks());
    ChunkGraphPolicy::save_structural_hotness(
        hs_map, engine.total_chunks(), (index_dir / "chunk_structural_hotness.bin").string());
    std::cout << "[ChunkGraph] Structural hotness index saved: " << engine.total_chunks() << " chunks.\n";

    std::cout << "Pure Reorder Algorithm Time: " << engine.get_reorder_time_ms() << " ms\n";
    std::cout << "Time windows: " << engine.time_window_directory().size() << "\n";
    std::cout << "Total chunks: " << engine.total_chunks() << "\n";
    std::cout << "Index records: " << engine.vertex_sparse_index().total_records() << "\n";
}

// ============================================================
// test-delete 模式：手动验证 mark_edge_deleted 的正确性
// ============================================================
//
// 覆盖三条验收标准：
//   [Check 1] 标记删除后，同一进程内立即查询，该边不应出现在结果里
//   [Check 2] flush() 落盘后重启（重新 load_from_disk），该边依然不出现
//   [Check 3] 标记一条不存在的边（src/dst/ts 不匹配任何记录），
//             应安全返回 false，不抛异常、不破坏数据
//
// 用法：
//   temporal_storage test-delete --data data/CollegeMsg.txt \
//       --storage-dir storage_files_test_delete
// 默认删除数据集里的第一条边；也可以用 --src/--dst/--ts 指定任意边
// （若指定的边不在数据集中，[Check 1]/[Check 2] 会打印 WARNING 提示重选）。

void run_test_delete(const ArgParser& args) {
    std::string data_path = args.get("--data");
    if (data_path.empty()) { std::cerr << "Missing --data\n"; return; }

    TemporalGraph graph;
    graph.load_from_file(data_path);
    if (graph.get_all_edges().empty()) {
        std::cerr << "Dataset has no edges, cannot run test-delete\n";
        return;
    }

    StorageConfig config = make_config(args);
    // 避免和普通 ingest/benchmark 跑出来的 storage_files 混在一起
    if (!args.has("--storage-dir")) {
        config.storage_dir = "storage_files_test_delete";
    }

    std::cout << "=== mark_edge_deleted manual test ===\n";
    std::cout << "Storage dir: " << config.storage_dir << "\n";

    // --- 1. 写入数据（StorageEngine 的公开构造函数会自动 truncate） ---
    StorageEngine engine(config, graph.num_vertices());
    engine.ingest(graph.get_all_edges());
    engine.flush();

    std::filesystem::path index_dir = std::filesystem::path(config.storage_dir) / "index";
    std::filesystem::create_directories(index_dir);
    graph.save_id_map((index_dir / "id_map.bin").string());

    // 选一条边作为删除目标：默认取数据集第一条边，也可通过 --src/--dst/--ts 指定
    const Edge& sample = graph.get_all_edges().front();
    int target_src      = args.get_int("--src", sample.src);
    int target_dst      = args.get_int("--dst", sample.dst);
    long long target_ts = args.get_ll("--ts", sample.timestamp);

    std::cout << "Target edge: (" << target_src << ", " << target_dst
              << ", " << target_ts << ")\n";

    // 查一个刚好覆盖 target_ts 的窗口 [target_ts, target_ts + 1)，
    // 统计返回结果里精确匹配 target 的边数
    auto count_matches = [&](StorageEngine& eng) {
        auto edges = eng.get_edges(target_src, target_ts, target_ts + 1);
        int cnt = 0;
        for (const auto& e : edges) {
            if (e.src == target_src && e.dst == target_dst && e.timestamp == target_ts) ++cnt;
        }
        return cnt;
    };

    // --- 2. 删除前先确认边确实存在，避免误判 ---
    int before = count_matches(engine);
    std::cout << "Before delete, matches found: " << before << "\n";
    if (before == 0) {
        std::cerr << "WARNING: target edge not found before deletion; "
                     "try a different --src/--dst/--ts.\n";
    }

    // --- 3. 标记删除 ---
    bool ok = engine.mark_edge_deleted(target_src, target_dst, target_ts);
    std::cout << "mark_edge_deleted returned: " << (ok ? "true" : "false") << "\n";

    // --- [Check 1] 同一进程内立即查询 ---
    int after = count_matches(engine);
    std::cout << "[Check 1] After delete (same process), matches found: " << after
              << (after == 0 ? "  -> PASS" : "  -> FAIL") << "\n";

    // --- [Check 2] flush + 重启（重新从磁盘加载） ---
    engine.flush();
    auto reloaded = StorageEngine::load_from_disk(config.storage_dir, config.cache_size);
    int after_restart = 0;
    {
        auto edges = reloaded->get_edges(target_src, target_ts, target_ts + 1);
        for (const auto& e : edges) {
            if (e.src == target_src && e.dst == target_dst && e.timestamp == target_ts) ++after_restart;
        }
    }
    std::cout << "[Check 2] After flush + reload, matches found: " << after_restart
              << (after_restart == 0 ? "  -> PASS" : "  -> FAIL") << "\n";

    // --- [Check 3] 删除一条明显不存在的边，应安全返回 false ---
    bool bogus_ret = reloaded->mark_edge_deleted(-1, -1, -1);
    std::cout << "[Check 3] mark_edge_deleted on bogus edge (-1,-1,-1) returned: "
              << (bogus_ret ? "true (unexpected)" : "false (expected)")
              << (!bogus_ret ? "  -> PASS" : "  -> FAIL") << "\n";

    std::cout << "=== test-delete finished ===\n";
}

// ============================================================
// query 模式
// ============================================================

void run_query(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    int cache_size = args.get_int("--cache-size", 32);

    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception&) {}

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& ex) {
        std::cerr << "Failed to load index: " << ex.what() << "\n";
        return;
    }

    ChunkManager chunk_manager(storage_dir, meta.edges_per_chunk, false, cache_size);
    QueryEngine query(chunk_manager, tw_dir, v_index, meta.num_vertices);

    std::string mode = args.get("--mode");
    if (mode.empty()) { std::cerr << "Missing --mode\n"; return; }

    auto t0 = std::chrono::high_resolution_clock::now();

    try {
        if (mode == "edges") {
            int vertex    = args.get_int("--vertex", -1);
            long long ts  = args.get_ll("--t-start", 0);
            long long te  = args.get_ll("--t-end", 0);
            auto edges    = query.get_edges(vertex, ts, te);
            auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::high_resolution_clock::now() - t0).count();
            std::cout << "Edges: " << edges.size() << "\n";
            for (const auto& e : edges)
                std::cout << e.src << " " << e.dst << " " << e.timestamp << "\n";
            std::cout << "Elapsed(us): " << us << "\n";

        } else if (mode == "neighbors") {
            int vertex    = args.get_int("--vertex", -1);
            long long ts  = args.get_ll("--t-start", 0);
            long long te  = args.get_ll("--t-end", 0);
            auto neighbors = query.get_neighbors(vertex, ts, te);
            auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::high_resolution_clock::now() - t0).count();
            std::cout << "Neighbors: " << neighbors.size() << "\n";
            for (int v : neighbors) std::cout << v << "\n";
            std::cout << "Elapsed(us): " << us << "\n";

        } else if (mode == "next") {
            int vertex      = args.get_int("--vertex", -1);
            long long t_cur = args.get_ll("--t-current", 0);
            auto edges      = query.get_next_active_edges(vertex, t_cur);
            auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::high_resolution_clock::now() - t0).count();
            std::cout << "Edges: " << edges.size() << "\n";
            for (const auto& e : edges)
                std::cout << e.src << " " << e.dst << " " << e.timestamp << "\n";
            std::cout << "Elapsed(us): " << us << "\n";

        } else if (mode == "snapshot") {
            long long ts = args.get_ll("--t-start", 0);
            long long te = args.get_ll("--t-end", 0);
            size_t scan_buffer_size = static_cast<size_t>(
                args.get_int("--scan-buffer-size", 64));

            // 流式接口：边以批次形式陆续到达，这里累计计数并逐条打印；
            // 总数只能在所有批次处理完后才知道，因此 "Edges: N" 改为在末尾输出。
            long long total_edges = 0;
            query.get_graph_snapshot(
                ts, te,
                [&](const std::vector<Edge>& batch) {
                    total_edges += static_cast<long long>(batch.size());
                    for (const auto& e : batch) {
                        std::cout << e.src << " " << e.dst << " " << e.timestamp << "\n";
                    }
                },
                nullptr,            // active_nodes：CLI 模式走全量扫描
                0.3f,
                scan_buffer_size);

            auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::high_resolution_clock::now() - t0).count();
            std::cout << "Edges: " << total_edges << "\n";
            std::cout << "Elapsed(us): " << us << "\n";

        } else {
            std::cerr << "Unknown mode: " << mode << "\n";
        }
    } catch (const std::exception& ex) {
        std::cerr << "Query failed: " << ex.what() << "\n";
    }
}

// ============================================================
// benchmark 模式
// ============================================================

// 查询参数：所有查询类型共用同一批随机起点和时间戳，保证对比公平
struct QueryParam {
    int vertex;
    long long t_start;
    long long t_end;     // Q1/Q3 用
    long long t_current; // Q2 用（= t_start）
};

struct BenchResult {
    // 延迟（微秒）
    long long avg_us = 0;
    // Chunk 统计
    long long total_chunk_reads = 0;  // cache miss 次数（真实读盘）
    long long total_cache_hits  = 0;  // LRU 命中次数
    long long total_bytes_read  = 0;  // 实际读盘字节数
    int       count             = 0;
};

// 从"真实活跃过"的节点和它们真实所在的 Time Window 生成查询，
// 而不是在 [0, num_vertices) × [min_ts, max_ts] 里纯均匀瞎猜。
//
// Q1 (edges)：查询区间直接取该记录所在 window 的 [t_start, t_end]，
//             保证这次查询必然命中该节点在这个窗口里的真实边。
// Q2 (next)： t_current 设为该 window 起始时刻的前一刻，保证这个
//             window（以及它之后所有仍然满足 t > t_current 的边）
//             都会被 get_next_active_edges 命中。
std::vector<QueryParam> generate_active_queries(
    const VertexSparseIndex& v_index,
    const TimeWindowDirectory& tw_dir,
    int num_queries,
    std::mt19937& rng)
{
    std::vector<QueryParam> queries;
    queries.reserve(num_queries);

    auto active = v_index.active_vertices();
    if (active.empty()) {
        throw std::runtime_error("generate_active_queries: no active vertices in index");
    }
    std::uniform_int_distribution<size_t> avdist(0, active.size() - 1);

    for (int i = 0; i < num_queries; ++i) {
        int u = active[avdist(rng)];
        auto records = v_index.all_records(u);
        // active_vertices() 保证 records 非空，这里不需要再判空
        std::uniform_int_distribution<size_t> rdist(0, records.size() - 1);
        const auto& rec = records[rdist(rng)];
        TimeWindowMeta win = tw_dir.window_at(rec.window_id);

        QueryParam q{};
        q.vertex    = u;
        q.t_start   = win.t_start;
        q.t_end     = win.t_end + 1;      // 左闭右开，+1 覆盖窗口末尾那条边
        q.t_current = win.t_start - 1;    // 保证该窗口的边都满足 timestamp > t_current
        queries.push_back(q);
    }
    return queries;
}

struct MultiHopQueryParam {
    int vertex;
    long long t_start;
    int start_window_id;
};

// runway_fraction: 只从前 (runway_fraction × 100)% 的时间窗口里选起点，
// 给级联留出后面 (1 - runway_fraction) 的窗口作为"未来"可供扩展。
// 例如 0.6 表示只在前 60% 的窗口里选起点，留 40% 的窗口给级联跑。
std::vector<MultiHopQueryParam> generate_multihop_queries(
    const VertexSparseIndex& v_index,
    const TimeWindowDirectory& tw_dir,
    int num_queries,
    double runway_fraction,
    std::mt19937& rng)
{
    int total_windows = static_cast<int>(tw_dir.size());
    int max_start_window = std::max(0, static_cast<int>(total_windows * runway_fraction) - 1);

    // 按 window_id 分层收集候选 (vertex, record)
    std::vector<std::vector<std::pair<int, VertexWindowRecord>>> per_window(max_start_window + 1);
    for (int u : v_index.active_vertices()) {
        for (const auto& rec : v_index.all_records(u)) {
            if (rec.window_id <= max_start_window) {
                per_window[rec.window_id].push_back({u, rec});
            }
        }
    }

    std::vector<int> eligible;
    for (int w = 0; w <= max_start_window; ++w) {
        if (!per_window[w].empty()) eligible.push_back(w);
    }
    if (eligible.empty()) {
        throw std::runtime_error("generate_multihop_queries: 没有满足 runway 条件的窗口，"
                                  "请调低 --runway-fraction");
    }

    // 按窗口均分配额，避免起点扎堆在候选数最多的少数几个窗口
    // （思路和你模拟脚本里 per-slice quota 一致）
    int base = num_queries / static_cast<int>(eligible.size());
    int rem  = num_queries % static_cast<int>(eligible.size());

    std::vector<MultiHopQueryParam> queries;
    queries.reserve(num_queries);
    for (size_t i = 0; i < eligible.size(); ++i) {
        int w = eligible[i];
        int quota = base + (static_cast<int>(i) < rem ? 1 : 0);
        auto& cands = per_window[w];
        std::uniform_int_distribution<size_t> dist(0, cands.size() - 1);
        for (int q = 0; q < quota; ++q) {
            const auto& [u, rec] = cands[dist(rng)];
            TimeWindowMeta win = tw_dir.window_at(rec.window_id);
            queries.push_back({u, win.t_start - 1, rec.window_id});
        }
    }
    return queries;
}

// ============================================================
// 固定查询集合：gen-queries 生成 / --queries-file 读取
// ============================================================
//
// 目的：窗口大小（buffer）扫描实验中，所有 buffer 必须使用完全相同的
// (起点顶点, 起始时间) 查询序列。原来的 generate_multihop_queries 依赖每个
// 存储目录自己的窗口划分，buffer 不同则查询集合不同，不满足控制变量。
//
// 查询只由原始数据决定，与存储布局无关：
//   - 顶点 ID 由 TemporalGraph::load_from_file 按首次出现顺序分配，与 ingest
//     使用的内部 ID 完全一致，不随 buffer / 重排策略变化。
//   - 把时间序前 runway_fraction 的边按到达序号等分成 num_queries 层，每层
//     在"有非自环出边的源顶点"中均匀随机取一个，起始时间取该顶点在该层内
//     首条非自环边的时间戳 - 1，保证任意 Δt>=1 时第一跳必有合法边，不会
//     因为窗口宽度或 Δt 太小而在第一跳就无边可走。
//
// 文件格式：首行 "# num_vertices <n>"，之后每行 "<vertex> <t_start>"。
 
void run_gen_queries(const ArgParser& args) {
    std::string data_path   = args.get("--data");
    std::string output_path = args.get("--output");
    if (data_path.empty() || output_path.empty()) {
        std::cerr << "Missing --data or --output\n";
        return;
    }
    int num_queries        = args.get_int("--num-queries", 100);
    int seed               = args.get_int("--seed", 42);
    double runway_fraction = std::stod(args.get("--runway-fraction", "0.6"));

    int num_vertices = 0;
    std::mt19937 rng(seed);
    std::vector<MultiHopQueryParam> queries;
    queries.reserve(num_queries);
    if (args.has("--stream")) {
        std::ifstream in(data_path);
        if (!in) { std::cerr << "Failed to open data file: " << data_path << "\n"; return; }

        // Pass 1: 映射全部顶点 ID 并统计总边数（要求输入文件已按时间外排序）
        std::unordered_map<long long, int> id_map;
        int next_id = 0;
        size_t total_edges = 0;
        std::string line;
        long long src_raw = 0, dst_raw = 0, ts = 0;
        while (std::getline(in, line)) {
            if (!parse_edge_line(line, src_raw, dst_raw, ts)) continue;
            if (id_map.find(src_raw) == id_map.end()) id_map.emplace(src_raw, next_id++);
            if (id_map.find(dst_raw) == id_map.end()) id_map.emplace(dst_raw, next_id++);
            ++total_edges;
        }
        num_vertices = next_id;
        const size_t limit = static_cast<size_t>(static_cast<double>(total_edges) * runway_fraction);
        if (num_queries <= 0 || limit < static_cast<size_t>(num_queries)) {
            std::cerr << "Invalid --num-queries / --runway-fraction for this dataset\n";
            return;
        }

        // Pass 2: 只扫描前 limit 条边，按分层区间 [lo, hi) 流式抽样
        in.clear();
        in.seekg(0, std::ios::beg);
        int q = 0;
        size_t hi = limit * static_cast<size_t>(q + 1) / static_cast<size_t>(num_queries);
        size_t edge_idx = 0;
        std::unordered_map<int, long long> first_ts;
        std::vector<int> srcs;

        auto flush_stratum = [&]() {
            if (!srcs.empty()) {
                std::uniform_int_distribution<size_t> dist(0, srcs.size() - 1);
                int u = srcs[dist(rng)];
                queries.push_back({u, first_ts[u] - 1, -1});
            }
            first_ts.clear();
            srcs.clear();
        };

        while (edge_idx < limit && std::getline(in, line)) {
            if (!parse_edge_line(line, src_raw, dst_raw, ts)) continue;
            int u = id_map[src_raw];
            int v = id_map[dst_raw];
            if (u != v && first_ts.emplace(u, ts).second) {
                srcs.push_back(u);
            }
            ++edge_idx;
            if (edge_idx == hi) {
                flush_stratum();
                ++q;
                if (q < num_queries) {
                    hi = limit * static_cast<size_t>(q + 1) / static_cast<size_t>(num_queries);
                }
            }
        }
    } else {
        TemporalGraph graph;
        graph.load_from_file(data_path);
        num_vertices = graph.num_vertices();
        const auto& edges = graph.get_all_edges();
        const size_t limit = static_cast<size_t>(static_cast<double>(edges.size()) * runway_fraction);
        if (num_queries <= 0 || limit < static_cast<size_t>(num_queries)) {
            std::cerr << "Invalid --num-queries / --runway-fraction for this dataset\n";
            return;
        }

        for (int q = 0; q < num_queries; ++q) {
            size_t lo = limit * static_cast<size_t>(q) / static_cast<size_t>(num_queries);
            size_t hi = limit * static_cast<size_t>(q + 1) / static_cast<size_t>(num_queries);

            std::unordered_map<int, long long> first_ts;
            std::vector<int> srcs;
            for (size_t i = lo; i < hi; ++i) {
                const Edge& e = edges[i];
                if (e.src == e.dst) continue;
                if (first_ts.emplace(e.src, e.timestamp).second) srcs.push_back(e.src);
            }
            if (srcs.empty()) continue;

            std::uniform_int_distribution<size_t> dist(0, srcs.size() - 1);
            int u = srcs[dist(rng)];
            queries.push_back({u, first_ts[u] - 1, -1});
        }
    }
 
    std::filesystem::path out_path(output_path);
    if (!out_path.parent_path().empty()) {
        std::filesystem::create_directories(out_path.parent_path());
    }
    std::ofstream out(output_path, std::ios::trunc);
    if (!out) { std::cerr << "Failed to write: " << output_path << "\n"; return; }
    out << "# num_vertices " << num_vertices << "\n";
    for (const auto& q : queries) out << q.vertex << " " << q.t_start << "\n";
 
    std::cout << "Generated " << queries.size() << " queries (seed=" << seed
              << ", runway=" << runway_fraction << ", num_vertices=" << num_vertices
              << ") -> " << output_path << "\n";
}
 
std::vector<MultiHopQueryParam> load_queries_file(const std::string& path, int expected_num_vertices) {
    std::ifstream in(path);
    if (!in) throw std::runtime_error("Failed to open --queries-file: " + path);
 
    std::vector<MultiHopQueryParam> queries;
    int file_num_vertices = -1;
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        if (line[0] == '#') {
            std::istringstream iss(line.substr(1));
            std::string key; int value = 0;
            if (iss >> key >> value && key == "num_vertices") file_num_vertices = value;
            continue;
        }
        std::istringstream iss(line);
        int v = 0; long long t = 0;
        if (!(iss >> v >> t)) continue;
        if (v < 0 || v >= expected_num_vertices) {
            throw std::runtime_error("queries file has vertex out of range: " + std::to_string(v));
        }
        queries.push_back({v, t, -1});
    }
    // 防止把另一个数据集生成的查询文件误用到当前存储上
    if (file_num_vertices != expected_num_vertices) {
        throw std::runtime_error("queries file num_vertices (" + std::to_string(file_num_vertices) +
                                 ") != storage num_vertices (" + std::to_string(expected_num_vertices) + ")");
    }
    if (queries.empty()) throw std::runtime_error("queries file is empty: " + path);
    return queries;
}

enum class TerminateReason { MAX_HOPS_REACHED, FRONTIER_LIMIT_HIT, NO_MORE_EDGES };

const char* terminate_reason_str(int r) {
    switch (static_cast<TerminateReason>(r)) {
        case TerminateReason::MAX_HOPS_REACHED:   return "max_hops_reached";
        case TerminateReason::FRONTIER_LIMIT_HIT: return "frontier_limit_hit";
        case TerminateReason::NO_MORE_EDGES:      return "no_more_edges";
    }
    return "unknown";
}

void run_benchmark(const ArgParser& args) {
    std::string data_path = args.get("--data");
    if (data_path.empty()) { std::cerr << "Missing --data\n"; return; }

    int num_queries = args.get_int("--num-queries", 100);
    int seed        = args.get_int("--seed", 42);
    std::string output_path = args.get("--output", "results/benchmark.csv");
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    size_t scan_buffer_size = static_cast<size_t>(args.get_int("--scan-buffer-size", 64));

    // --- 1. 写入数据 ---
    TemporalGraph graph;
    graph.load_from_file(data_path);

    StorageConfig config = make_config(args);

    std::cout << "Ingesting with reorder=" << args.get("--reorder", "causal_bfds") << " ...\n";
    StorageEngine engine(config, graph.num_vertices());
    engine.ingest(graph.get_all_edges());
    engine.flush();

    std::filesystem::path index_dir = std::filesystem::path(storage_dir) / "index";
    std::filesystem::create_directories(index_dir);
    graph.save_id_map((index_dir / "id_map.bin").string());

    save_chunk_structural_hotness(config.storage_dir, graph, engine.vertex_sparse_index(), engine.total_chunks());

    std::cout << "Pure Reorder Algorithm Time: " << engine.get_reorder_time_ms() << " ms\n";
    std::cout << "Time windows: " << engine.time_window_directory().size()
              << "  Total chunks: " << engine.total_chunks() << "\n";

    // --- 2. 生成固定查询列表（所有查询类型共用） ---
    std::mt19937 rng(seed);
    int n_v       = std::max(1, graph.num_vertices());
    long long min_ts = graph.min_timestamp();
    long long max_ts = graph.max_timestamp();
    if (max_ts <= min_ts) { min_ts = 0; max_ts = 1; }

    std::vector<QueryParam> queries = generate_active_queries(engine.vertex_sparse_index(), engine.time_window_directory(), num_queries, rng);

    // --- 3. 运行各类查询，采集延迟 + chunk 统计 ---
    QueryEngine query(engine.chunk_manager(),
                      engine.time_window_directory(),
                      engine.vertex_sparse_index());
    ChunkManager& cm = engine.chunk_manager();

    auto run = [&](const std::string& type) -> BenchResult {
        BenchResult res;
        res.count = num_queries;
        long long total_us = 0;

        for (const auto& q : queries) {
            cm.reset_stats();  // 每次查询前重置统计（不清 Page Cache，由脚本控制）

            auto t0 = std::chrono::high_resolution_clock::now();
            if (type == "edges") {
                query.get_edges(q.vertex, q.t_start, q.t_end);
            } else if (type == "neighbors") {
                query.get_neighbors(q.vertex, q.t_start, q.t_end);
            } else if (type == "next") {
                query.get_next_active_edges(q.vertex, q.t_current);
            } else if (type == "snapshot") {
                query.get_graph_snapshot(// benchmark 只关心 chunk 访问代价，批次内容直接丢弃即可
                    q.t_start, q.t_end,
                    [](const std::vector<Edge>&) {},
                    nullptr, 0.3f, scan_buffer_size);
            }
            auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::high_resolution_clock::now() - t0).count();

            total_us            += us;
            res.total_chunk_reads += cm.total_chunk_reads();
            res.total_cache_hits  += cm.cache_hits();
            res.total_bytes_read  += static_cast<long long>(cm.total_bytes_read());
        }

        res.avg_us = total_us / std::max(1, num_queries);
        return res;
    };

    auto r_edges    = run("edges");
    auto r_next     = run("next");
    auto r_snapshot = run("snapshot");

    // --- 4. 输出结果 ---
    std::cout << "\n=== Benchmark Results ===\n";
    std::cout << "query_type\tavg_us\tchunk_reads\tcache_hits\tbytes_read\tcount\n";
    for (const auto& [label, r] : std::vector<std::pair<std::string, BenchResult>>{
            {"edges",    r_edges},
            {"next",     r_next},
            {"snapshot", r_snapshot}}) {
        std::cout << label << "\t" << r.avg_us
                  << "\t" << r.total_chunk_reads / std::max(1, num_queries)
                  << "\t" << r.total_cache_hits  / std::max(1, num_queries)
                  << "\t" << r.total_bytes_read  / std::max(1, num_queries)
                  << "\t" << r.count << "\n";
    }

    // --- 5. 写 CSV ---
    std::filesystem::create_directories(
        std::filesystem::path(output_path).parent_path());
    std::ofstream out(output_path, std::ios::trunc);
    out << "query_type,avg_us,avg_chunk_reads,avg_cache_hits,avg_bytes_read,count\n";
    for (const auto& [label, r] : std::vector<std::pair<std::string, BenchResult>>{
            {"edges",    r_edges},
            {"next",     r_next},
            {"snapshot", r_snapshot}}) {
        out << label << ","
            << r.avg_us << ","
            << r.total_chunk_reads / std::max(1, num_queries) << ","
            << r.total_cache_hits  / std::max(1, num_queries) << ","
            << r.total_bytes_read  / std::max(1, num_queries) << ","
            << r.count << "\n";
    }
    std::cout << "Results written to: " << output_path << "\n";

    // --- 6. 写摄取/重排统计 CSV ---
    std::string ingest_output = "results/ingest_stats.csv";
    bool write_header = !std::filesystem::exists(ingest_output);
    std::ofstream iout(ingest_output, std::ios::app); // 用 app 追加模式，方便对比不同参数

    if (write_header) {
        iout << "data,reorder_mode,lambda,gamma,total_edges,total_chunks,reorder_time_ms\n";
    }

    iout << config.storage_dir << "," << args.get("--data") << ","
        << args.get("--reorder", "causal_bfds") << ","
        << config.lambda << ","
        << config.gamma << ","
        << engine.vertex_sparse_index().total_records() << "," // 示例：总记录数
        << engine.total_chunks() << ","
        << engine.get_reorder_time_ms() << "\n";

    std::cout << "Ingest stats appended to: " << ingest_output << "\n";
    }

void run_benchmark_query(const ArgParser& args) {
    int num_queries = args.get_int("--num-queries", 100);
    int seed        = args.get_int("--seed", 42);
    std::string output_path = args.get("--output", "results/benchmark_query.csv");
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    int cache_size = args.get_int("--cache-size", 32);
    size_t scan_buffer_size = static_cast<size_t>(args.get_int("--scan-buffer-size", 64));

    std::cout << "Loading storage engine from: " << storage_dir << "\n";
    
    // 直接从磁盘加载元数据和索引，不读取 .txt 文件
    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, cache_size);
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);

    std::cout << "Time windows: " << tw_dir.size() 
              << "  Total chunks: " << cm.total_chunks() << "\n";

    // 生成固定查询列表
    std::mt19937 rng(seed);
    int n_v = std::max(1, meta.num_vertices);
    long long min_ts = meta.min_timestamp;
    long long max_ts = meta.max_timestamp;
    if (max_ts <= min_ts) { min_ts = 0; max_ts = 1; }

    std::vector<QueryParam> queries = generate_active_queries(v_index, tw_dir, num_queries, rng);

    auto run = [&](const std::string& type) -> BenchResult {
        BenchResult res;
        res.count = num_queries;
        long long total_us = 0;

        for (const auto& q : queries) {
            cm.reset_stats(); 

            auto t0 = std::chrono::high_resolution_clock::now();
            if (type == "edges") {
                query.get_edges(q.vertex, q.t_start, q.t_end);
            } else if (type == "next") {
                query.get_next_active_edges(q.vertex, q.t_current);
            } else if (type == "snapshot") {
                query.get_graph_snapshot(
                    q.t_start, q.t_end,
                    [](const std::vector<Edge>&) {},
                    nullptr, 0.3f, scan_buffer_size);
            }
            auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::high_resolution_clock::now() - t0).count();

            total_us += us;
            res.total_chunk_reads += cm.total_chunk_reads();
            res.total_cache_hits  += cm.cache_hits();
            res.total_bytes_read  += static_cast<long long>(cm.total_bytes_read());
        }

        res.avg_us = total_us / std::max(1, num_queries);
        return res;
    };

    auto r_edges    = run("edges");
    auto r_next     = run("next");
    auto r_snapshot = run("snapshot");

    // 打印并输出结果
    std::cout << "\n=== Benchmark-Query Results ===\n";
    std::cout << "query_type\tavg_us\tchunk_reads\tcache_hits\tbytes_read\tcount\n";
    for (const auto& [label, r] : std::vector<std::pair<std::string, BenchResult>>{
            {"edges",    r_edges},
            {"next",     r_next},
            {"snapshot", r_snapshot}}) {
        std::cout << label << "\t" << r.avg_us
                  << "\t" << static_cast<double>(r.total_chunk_reads) / std::max(1, num_queries)
                  << "\t" << static_cast<double>(r.total_cache_hits) / std::max(1, num_queries)
                  << "\t" << static_cast<double>(r.total_bytes_read) / std::max(1, num_queries)
                  << "\t" << r.count << "\n";
    }

    std::filesystem::create_directories(
        std::filesystem::path(output_path).parent_path());
    std::ofstream out(output_path, std::ios::trunc);
    out << "query_type,avg_us,avg_chunk_reads,avg_cache_hits,avg_bytes_read,count\n";
    for (const auto& [label, r] : std::vector<std::pair<std::string, BenchResult>>{
            {"edges",    r_edges},
            {"next",     r_next},
            {"snapshot", r_snapshot}}) {
        out << label << ","
            << r.avg_us << ","
            << static_cast<double>(r.total_chunk_reads) / std::max(1, num_queries) << ","
            << static_cast<double>(r.total_cache_hits) / std::max(1, num_queries) << ","
            << static_cast<double>(r.total_bytes_read) / std::max(1, num_queries) << ","
            << r.count << "\n";
    }
    std::cout << "Results written to: " << output_path << "\n";
}

// 新增一个 benchmark 模式，例如 --mode multihop
// 语义：从 (src, t_start) 出发，做真实的多跳时态 BFS，
// 每跳对 frontier 里的每个节点调用一次 get_next_active_edges，
// chunk_reads/bytes_read 走真实 ChunkManager + LRU，整个多跳过程只 reset_stats() 一次，
// 统计的是"完成这一整个 K 跳查询"总共读了多少 chunk —— 这才是 CausalBFDS 真正要优化的量。

struct MultiHopResult {
    long long chunk_reads;
    long long bytes_read;
    long long elapsed_us;
    long long data_load_us;
    int hops_completed;
    int nodes_visited;
    int effective_hops;  // 实际扩展的跳数
    TerminateReason terminate_reason;
};

MultiHopResult run_multihop_query(
    QueryEngine& query, ChunkManager& cm,
    int src, long long t_start, int max_hops,
    int max_frontier_size, /* 安全阀，防止 hub 节点在几跳内炸穿全图 */
    long long max_delta_t = 0 /* 可选限制，若 t_next - t_start > max_delta_t 则不再扩展下一跳 */
)
{
    cm.reset_stats();  // 整个多跳查询只清一次，累积统计才有意义

    std::unordered_map<int, long long> frontier{{src, t_start}};
    std::unordered_set<int> visited{src};
    int hop = 0;
    
    long long total_retrieval_us = 0; 
    auto t0 = std::chrono::high_resolution_clock::now();

    int effective_hops = 0;  // 实际扩展的跳数（可能因为 frontier 为空而提前终止）
    bool frontier_hit = false;

    for (; hop < max_hops && !frontier.empty(); ++hop) {
        std::unordered_map<int, long long> next_frontier;
        for (const auto& [u, t_u] : frontier) {
            // 复用已经改好的、走真实磁盘的 get_next_active_edges
            auto get_start = std::chrono::high_resolution_clock::now();
            // auto edges = query.get_next_active_edges(u, t_u);
            std::vector<Edge> edges;
            if (max_delta_t > 0) {
                long long t_max = t_u + max_delta_t;
                edges = query.get_next_active_edges_bounded(u, t_u, t_max);
            } else {
                edges = query.get_next_active_edges(u, t_u);
            }
            auto get_end = std::chrono::high_resolution_clock::now();
            total_retrieval_us += std::chrono::duration_cast<std::chrono::microseconds>(get_end - get_start).count();
            for (const auto& e : edges) {
                if (visited.count(e.dst)) continue;
                auto it = next_frontier.find(e.dst);
                if (it == next_frontier.end() || e.timestamp < it->second) {
                    next_frontier[e.dst] = e.timestamp;
                }
            }
        }
        const bool expanded = !next_frontier.empty();
        if (expanded) effective_hops++;
        for (const auto& [v, t] : next_frontier) visited.insert(v);
        frontier.swap(next_frontier);

        if ((int)visited.size() > max_frontier_size) {
            frontier_hit = true;
            break;  // 安全阀触发，提前停止
        }
    }
    auto t1 = std::chrono::high_resolution_clock::now();

    MultiHopResult res{};
    res.chunk_reads    = cm.total_chunk_reads();
    res.bytes_read      = static_cast<long long>(cm.total_bytes_read());
    res.hops_completed  = hop;
    res.effective_hops  = effective_hops;  // 实际扩展的跳数
    if (frontier_hit)                                       res.terminate_reason = TerminateReason::FRONTIER_LIMIT_HIT;
    else if (frontier.empty() && effective_hops < max_hops) res.terminate_reason = TerminateReason::NO_MORE_EDGES;
    else                                                    res.terminate_reason = TerminateReason::MAX_HOPS_REACHED;

    res.nodes_visited   = static_cast<int>(visited.size());
    res.elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    res.data_load_us    = total_retrieval_us;
    return res;
}

// ============================================================
// benchmark-multihop 模式：真实多跳时态 BFS，完整走磁盘 I/O
// ============================================================

void run_benchmark_multihop(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    int cache_size          = args.get_int("--cache-size", 32);
    int num_queries         = args.get_int("--num-queries", 200);
    int seed                = args.get_int("--seed", 42);
    int max_hops            = args.get_int("--max-hops", 4);
    int max_frontier_size   = args.get_int("--max-frontier-size", 200000);
    double runway_fraction  = std::stod(args.get("--runway-fraction", "0.6"));
    long long max_delta_t     = args.get_ll("--max-delta-t", 0); // 可选限制，若 t_next - t_start > max_delta_t 则不再扩展下一跳
    std::string output_path = args.get("--output", "results/benchmark_multihop.csv");
    // label：方便脚本区分是哪个策略/哪次跑的，不传就用 storage_dir 当标签
    std::string label       = args.get("--label", storage_dir);
    // 固定查询集合：由 gen-queries 生成，所有 buffer/布局共用同一份文件（不传则沿用旧的按窗口随机生成）
    std::string queries_file     = args.get("--queries-file", "");
    // 逐查询输出：用于核对不同 buffer 下同一查询的 nodes_visited 是否一致，以及做配对比较
    std::string per_query_output = args.get("--per-query-output", "");


    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, cache_size);
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);

    std::cout << "Loaded storage: " << storage_dir
              << "  windows=" << tw_dir.size()
              << "  chunks=" << cm.total_chunks() << "\n";

    std::mt19937 rng(seed);
    std::vector<MultiHopQueryParam> queries;
    try {
        if (!queries_file.empty()) {
            queries = load_queries_file(queries_file, meta.num_vertices);
            std::cout << "Loaded " << queries.size() << " fixed queries from " << queries_file << "\n";
        } else {
            queries = generate_multihop_queries(v_index, tw_dir, num_queries, runway_fraction, rng);
        }
    } catch (const std::exception& e) {
        std::cerr << "query generation/loading failed: " << e.what()
                  << "  (旧模式可试试调低 --runway-fraction)\n";
        return;
    }

    long long sum_chunk_reads = 0, sum_bytes_read = 0, sum_hops = 0, sum_nodes = 0,sum_elapsed_us = 0, sum_data_load_us = 0;
    int cnt_max_hops = 0, cnt_frontier = 0, cnt_no_edges = 0;

    std::ofstream pq;
    if (!per_query_output.empty()) {
        std::filesystem::path pq_path(per_query_output);
        if (!pq_path.parent_path().empty()) std::filesystem::create_directories(pq_path.parent_path());
        const bool pq_header = !std::filesystem::exists(per_query_output);
        pq.open(per_query_output, std::ios::app);
        if (pq_header) {
            pq << "label,qid,vertex,t_start,max_hops,max_delta_t,effective_hops,nodes_visited,"
                  "chunk_reads,bytes_read,elapsed_us,data_load_us,terminate_reason\n";
        }
    }
    size_t qid = 0;
 
    for (const auto& q : queries) {
        auto r = run_multihop_query(query, cm, q.vertex, q.t_start, max_hops, max_frontier_size, max_delta_t);
        if (pq.is_open()) {
            pq << label << "," << qid << "," << q.vertex << "," << q.t_start << ","
               << max_hops << "," << max_delta_t << "," << r.effective_hops << "," << r.nodes_visited << ","
               << r.chunk_reads << "," << r.bytes_read << "," << r.elapsed_us << "," << r.data_load_us << ","
               << terminate_reason_str(static_cast<int>(r.terminate_reason)) << "\n";
        }
        ++qid;
        sum_chunk_reads += r.chunk_reads;
        sum_bytes_read  += r.bytes_read;
        sum_hops        += r.hops_completed;
        sum_nodes       += r.nodes_visited;
        sum_elapsed_us += r.elapsed_us;
        sum_data_load_us += r.data_load_us;
        switch (r.terminate_reason) {
            case TerminateReason::MAX_HOPS_REACHED:   ++cnt_max_hops; break;
            case TerminateReason::FRONTIER_LIMIT_HIT: ++cnt_frontier; break;
            case TerminateReason::NO_MORE_EDGES:      ++cnt_no_edges; break;
        }
    }


    int n = static_cast<int>(queries.size());
    double avg_chunk_reads = n ? double(sum_chunk_reads) / n : 0.0;
    double avg_bytes_read  = n ? double(sum_bytes_read)  / n : 0.0;
    double avg_hops        = n ? double(sum_hops)        / n : 0.0;
    double avg_nodes       = n ? double(sum_nodes)       / n : 0.0;
    double avg_elapsed_us   = n ? double(sum_elapsed_us)   / n : 0.0;
    double avg_data_load_us  = n ? double(sum_data_load_us)  / n : 0.0;

    std::cout << "\n=== Multi-Hop Benchmark Results [" << label << "] ===\n";
    std::cout << "max_hops=" << max_hops << " runway_fraction=" << runway_fraction
              << " queries=" << n << "\n";
    std::cout 
              << "avg_latency_us=" << avg_elapsed_us << " us (" << avg_elapsed_us / 1000.0 << " ms)"
              << "  avg_data_load_us=" << avg_data_load_us << " us (" << avg_data_load_us / 1000.0 << " ms)"
              << "  avg_chunk_reads=" << avg_chunk_reads
              << "  avg_bytes_read=" << avg_bytes_read
              << "  avg_hops_completed=" << avg_hops
              << "  avg_nodes_visited=" << avg_nodes << "\n";
    std::cout << "terminate reasons: max_hops_reached=" << cnt_max_hops
              << " (" << (n ? 100.0*cnt_max_hops/n : 0.0) << "%)"
              << "  frontier_limit_hit=" << cnt_frontier
              << " (" << (n ? 100.0*cnt_frontier/n : 0.0) << "%)"
              << "  no_more_edges=" << cnt_no_edges
              << " (" << (n ? 100.0*cnt_no_edges/n : 0.0) << "%)\n";

    // 追加写入（同一个 output 文件可以被多次调用叠加成一张 hops 扫描表）
    std::filesystem::create_directories(std::filesystem::path(output_path).parent_path());
    bool write_header = !std::filesystem::exists(output_path);
    std::ofstream out(output_path, std::ios::app);
    if (write_header) {
        out << "label,max_hops,runway_fraction,avg_elapsed_us,avg_data_load_us,avg_chunk_reads,avg_bytes_read,"
               "avg_hops_completed,avg_nodes_visited,"
               "pct_max_hops_reached,pct_frontier_limit_hit,pct_no_more_edges,count\n";
    }
    out << label << "," << max_hops << "," << runway_fraction << ","
        << avg_elapsed_us << "," << avg_data_load_us << "," << avg_chunk_reads << "," << avg_bytes_read << ","
        << avg_hops << "," << avg_nodes << ","
        << (n ? 100.0*cnt_max_hops/n : 0.0) << ","
        << (n ? 100.0*cnt_frontier/n : 0.0) << ","
        << (n ? 100.0*cnt_no_edges/n : 0.0) << ","
        << n << "\n";
    std::cout << "Appended to: " << output_path << "\n";
}

// ============================================================
// benchmark-snapshot 模式：Q3 active_nodes 泛化性(b) + density_threshold(b) +
//                          双缓冲预取 ablation(a) 共用的实验命令
// ============================================================
//
// 背景：get_graph_snapshot 已经支持 active_nodes + density_threshold，但目前
// run_query/run_benchmark/run_benchmark_query 三处调用全部硬编码 active_nodes=
// nullptr，稀疏过滤路径从未被真实测过；同时 std::async 双缓冲预取的价值也从未
// 单独验证过（原有 benchmark 用的 callback 都是 no-op，测不出"预取与处理重叠"
// 这件事本身的收益，只测得出"合并连续 chunk 读"的收益）。这个命令把两件事都
// 接上了：
//
//   [实验 b：active_nodes 泛化性 + 阈值定位]
//   1. --active-nodes-file 从外部文件读入一批 vertex id，作为 active_nodes 传给
//      get_graph_snapshot（典型来源：Python 端跑 PageRank-delta 或 k-core-peeling
//      产出的某一轮候选集，导出成一行一个 id 的文本文件）。
//   2. --density-threshold 可以显式覆盖成 1.5（density < 1.5 恒真，强制走稀疏
//      过滤路径）或 0.0（density < 0.0 恒假，强制走全量路径），从而对同一批
//      active_nodes 拿到"稀疏路径代价"和"全量路径代价"两个数，而不是让系统
//      按 0.3f 默认阈值自动二选一。两条曲线画出来，交点就是这个布局下真实
//      划算的阈值，不用猜。
//   3. 不传 --active-nodes-file 时 active_nodes=nullptr，退化为无条件全量
//      扫描（可以用来跑"完全不给 active_nodes 时的基线"这一档，供对比）。
//
//   [实验 a：双缓冲预取 ablation]
//   4. --enable-prefetch 0/1：透传给 get_graph_snapshot 的同名参数，关闭时走
//      query_engine 里新加的严格串行分支（读完这批->处理这批->再读下一批，
//      不起 std::async）。
//   5. --work-per-edge <n>：callback 不再是 no-op，改成对每条边做 n 次乘加，
//      模拟下游消费者（比如 PageRank 单轮更新）的处理成本，作为可控自变量。
//      默认 0，此时行为等价于之前的 no-op callback，不影响实验 b 的结果。
//      扫描 work_per_edge 同时对比 enable_prefetch=0/1 两条 wall-clock 时间，
//      才能把"双缓冲预取重叠"的价值和 scan_buffer_size 的"合并读"价值分开看。
//
// 每次调用只测一次 get_graph_snapshot 的代价（chunk_reads/cache_hits/
// bytes_read/elapsed_us，以及 work_per_edge>0 时的 sink 校验值），设计上是给
// Python 端脚本反复调用用的：外层脚本负责在每一轮/每种布局/每个参数组合之间
// 切换、清 Page Cache（同一进程内的 LRU 缓存本身每次启动都是空的，符合两阶段
// 实验方法论），这里只负责单次测量 + 追加写 CSV。实验 a、b 共用同一张输出表、
// 同一套字段，靠 label 自己区分。
//
// 用法示例（实验 b）：
//   ./temporal_storage benchmark-snapshot \
//       --storage-dir storage_wiki_temporal \
//       --t-start 1082000000 --t-end 1090000000 \
//       --active-nodes-file active_nodes_pagerank_round3.txt \
//       --density-threshold 1.5 \
//       --label pagerank_r3_temporal_forced_sparse \
//       --output results/q3_experiments.csv
//
// 用法示例（实验 a，固定 active_nodes=nullptr 走全量路径，只看预取效果）：
//   ./temporal_storage benchmark-snapshot \
//       --storage-dir storage_wiki_temporal \
//       --t-start 1082000000 --t-end 1090000000 \
//       --scan-buffer-size 64 \
//       --enable-prefetch 1 --work-per-edge 50 \
//       --label temporal_prefetch_on_work50 \
//       --output results/q3_experiments.csv
 
void run_benchmark_snapshot(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    int cache_size           = args.get_int("--cache-size", 32);
    long long t_start        = args.get_ll("--t-start", 0);
    long long t_end          = args.get_ll("--t-end", 0);
    size_t scan_buffer_size  = static_cast<size_t>(args.get_int("--scan-buffer-size", 64));
    float density_threshold  = static_cast<float>(std::stod(args.get("--density-threshold", "0.3")));
    std::string active_nodes_path = args.get("--active-nodes-file", "");
    std::string label        = args.get("--label", storage_dir);
    std::string output_path  = args.get("--output", "results/q3_active_nodes.csv");
 
    // --- 实验(a)专用参数：双缓冲预取 ablation ---
    // enable_prefetch=0 时走 query_engine 里新加的严格串行分支，其余行为不变。
    bool enable_prefetch = args.get_int("--enable-prefetch", 1) != 0;
    // bool enable_chunk_header_filter = args.get_int("--enable-chunk-header-filter", 0) != 0;
    // work_per_edge：每条边在 callback 里重复做多少次乘加，模拟下游消费者
    // （比如 PageRank 单轮更新 score[dst] += score[src]/outdeg[src]）的处理成本。
    // 默认 0 = 保持原来的 no-op 行为（(b) 实验只关心 chunk_reads，不需要模拟计算量）。
    // >0 时才是(a) 实验要扫的自变量。
    int work_per_edge = args.get_int("--work-per-edge", 0);
    // verbose_profile：打印 query_engine 内部 read/callback/wait 分段耗时，
    // 用于诊断双缓冲有没有真的把 I/O 藏起来。默认关闭，避免污染批量跑分。
    bool verbose_profile = args.get_int("--verbose-profile", 0) != 0;

    // 缓存替换策略选择
    std::string cache_policy_name = args.get("--cache-policy", "lru");  // lru | fifo | chunkgraph | aep | tac
    int  tac_sample_step = args.get_int("--tac-sample-step", 32);
    bool tac_enable_decay = args.get_int("--tac-enable-decay", 1) != 0;

    if (cache_policy_name == "tac_nodecay") {
        cache_policy_name = "tac";
        tac_enable_decay = false;
    }

    // Q3 路由模式：fixed_threshold（默认，向后兼容，行为与升级前完全一致）
    // | cost_model（动态比较 Cr_ours/Cs_ours）。cost_model 模式下
    // density_threshold 参数被忽略，判断依据换成下面这几个代价模型参数。
    RoutingMode routing_mode = parse_routing_mode(args.get("--routing-mode", "fixed_threshold"));
    CostModelConfig cost_model_config = make_cost_model_config(args);
 
    if (t_end <= t_start) {
        std::cerr << "Missing or invalid --t-start/--t-end (require t_end > t_start)\n";
        return;
    }
 
    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }
 
    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    std::unique_ptr<CachePolicy> cache_policy;
    if (cache_policy_name == "lru") {
        cache_policy = std::make_unique<LRUPolicy>();
    } else if (cache_policy_name == "fifo") {
        cache_policy = std::make_unique<FIFOPolicy>();
    } else if (cache_policy_name == "chunkgraph") {
        auto hs_map = load_chunk_structural_hotness(storage_dir, meta.total_chunks);
        cache_policy = std::make_unique<ChunkGraphPolicy>(hs_map, meta.total_chunks, 0.5);
    } else if (cache_policy_name == "aep") {
        cache_policy = std::make_unique<AEPPolicy>(meta.total_chunks);
    } else if (cache_policy_name == "tac") {
        cache_policy = std::make_unique<TACPolicy>(
            v_index, meta.num_vertices, meta.total_chunks, cache_size, tac_sample_step, tac_enable_decay);
    } else {
        std::cerr << "Unknown --cache-policy: " << cache_policy_name << " (expected lru|fifo|chunkgraph|aep|tac)\n";
        return;
    }

    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, cache_size);
    cm.set_cache_policy(cache_policy.get());
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);
 
    // --- 读取 active_nodes（可选，不传则 nullptr = 无条件全量扫描） ---
    // 文件格式：纯文本，一个整数一个 token，空白符（换行/空格）分隔均可，
    // 用 >> 逐个读取，不对内部 id 是否越界做过滤——越界 id 在
    // vertex_index_.query() 内部会被自然忽略（不会匹配到任何记录），
    // 不会导致崩溃，但会被计入 active_node_count / density，
    // 调用方（Python 端）需要自己保证传入的是内部 id 而不是原始数据集 id
    // （两者的映射关系见 id_map.bin，由 TemporalGraph::save_id_map 写出）。
    std::vector<int> active_nodes;
    const std::vector<int>* active_nodes_ptr = nullptr;
    if (!active_nodes_path.empty()) {
        std::ifstream in(active_nodes_path);
        if (!in) {
            std::cerr << "Failed to open --active-nodes-file: " << active_nodes_path << "\n";
            return;
        }
        int v;
        while (in >> v) active_nodes.push_back(v);
        active_nodes_ptr = &active_nodes;
    }
 
    double density = (meta.num_vertices > 0)
        ? static_cast<double>(active_nodes.size()) / static_cast<double>(meta.num_vertices)
        : 0.0;
 
    // --- 执行一次 snapshot 扫描 ---
    cm.reset_stats();
    long long total_edges = 0;
    // sink：累积 work_per_edge>0 时的计算结果，并在最后写进 cout/CSV。
    // 纯粹是为了防止编译器在优化时把"没有人使用结果"的计算当死代码删掉——
    // work_per_edge=0（(b) 实验默认场景）时这里恒为 0，不影响任何已有结果。
    double sink = 0.0;
    SnapshotProfile profile;
 
    auto t0 = std::chrono::high_resolution_clock::now();
    query.get_graph_snapshot(
        t_start, t_end,
        [&](const std::vector<Edge>& batch) {
            total_edges += static_cast<long long>(batch.size());
            if (work_per_edge <= 0) return;
            // 模拟下游消费者对这一批边的处理成本：每条边做 work_per_edge 次
            // 乘加，不依赖真实图算法逻辑，只是把"处理耗时"变成一个可控的
            // 自变量，用来对比 enable_prefetch on/off 的 wall-clock 差异。
            double local = 0.0;
            for (const auto& e : batch) {
                double x = static_cast<double>(e.src) * 1.0000001 +
                           static_cast<double>(e.timestamp);
                for (int k = 0; k < work_per_edge; ++k) {
                    x = x * 1.0000001 + 0.0000001;
                }
                local += x;
            }
            sink += local;
        },
        active_nodes_ptr,
        density_threshold,
        scan_buffer_size,
        enable_prefetch,
        verbose_profile,
        &profile,
        routing_mode,
        cost_model_config,
        true/*enable_chunk_header_filter*/);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::high_resolution_clock::now() - t0).count();
 
    long long chunk_reads = cm.total_chunk_reads();
    long long cache_hits  = cm.cache_hits();
    long long bytes_read  = static_cast<long long>(cm.total_bytes_read());
 
    std::cout << "\n=== Benchmark-Snapshot Result [" << label << "] ===\n";
    std::cout << "active_nodes=" << active_nodes.size()
              << "  num_vertices=" << meta.num_vertices
              << "  density=" << density
              << "  density_threshold=" << density_threshold << "\n";
    std::cout << "routing_mode=" << (routing_mode == RoutingMode::COST_MODEL ? "cost_model" : "fixed_threshold");
    if (routing_mode == RoutingMode::COST_MODEL) {
        std::cout << "  seq_bandwidth=" << cost_model_config.seq_bandwidth_mbps << "MB/s"
                  << "  rand_bandwidth=" << cost_model_config.rand_bandwidth_mbps << "MB/s"
                  << "  alpha=" << cost_model_config.alpha;
    }
    std::cout << "\n";
    if (routing_mode == RoutingMode::COST_MODEL) {
        std::cout << "alpha_short_circuited=" << (profile.alpha_short_circuited ? "true" : "false")
                  << "  routing_used_cost_model=" << (profile.routing_used_cost_model ? "true" : "false")
                  << "  cs_estimate_ms=" << profile.cs_estimate_ms
                  << "  cr_estimate_ms=" << profile.cr_estimate_ms
                  << "  sseq_bytes=" << profile.sseq_bytes
                  << "  sran_bytes=" << profile.sran_bytes << "\n";
    }
    std::cout << "enable_prefetch=" << (enable_prefetch ? "true" : "false")
              << "  work_per_edge=" << work_per_edge
              << "  sink=" << sink << "\n";
    std::cout << "chunk_reads=" << chunk_reads
              << "  cache_hits=" << cache_hits
              << "  bytes_read=" << bytes_read
              << "  edges_scanned=" << total_edges
              << "  elapsed_us=" << us << "\n";
 
    // 追加写入：同一个 output 文件可以被 Python 脚本反复调用叠加成一张
    // "布局 x 生成器 x 轮次 x 强制路径"（实验 b）或
    // "布局 x work_per_edge x enable_prefetch"（实验 a）的完整扫描表，
    // 供后续统一分析。两个实验共用同一张表、同一套字段，靠 label 自己区分。
    // routing_mode==fixed_threshold 时新增的 cost_model 诊断列全部写 0/false，
    // 不影响旧数据的解读方式。
    std::filesystem::create_directories(std::filesystem::path(output_path).parent_path());
    bool write_header = !std::filesystem::exists(output_path);
    std::ofstream out(output_path, std::ios::app);
    if (write_header) {
        out << "label,storage_dir,t_start,t_end,active_node_count,num_vertices,density,"
               "density_threshold,scan_buffer_size,enable_prefetch,work_per_edge,sink,"
               "chunk_reads,cache_hits,bytes_read,edges_scanned,elapsed_us,"
               "used_sparse_filter,candidate_build_us,read_total_us,callback_total_us,wait_total_us,"
               "routing_mode,seq_bandwidth_mbps,rand_bandwidth_mbps,cost_model_alpha,"
               "alpha_short_circuited,routing_used_cost_model,cs_estimate_ms,cr_estimate_ms,"
               "sseq_bytes,sran_bytes\n"; // 新增 10 列
    }
    out << label << "," << storage_dir << "," << t_start << "," << t_end << ","
        << active_nodes.size() << "," << meta.num_vertices << "," << density << ","
        << density_threshold << "," << scan_buffer_size << ","
        << (enable_prefetch ? 1 : 0) << "," << work_per_edge << "," << sink << ","
        << chunk_reads << "," << cache_hits << "," << bytes_read << ","
        << total_edges << "," << us << ","
        << (profile.used_sparse_filter ? 1 : 0) << ","
        << profile.candidate_build_us << ","
        << profile.read_total_us << ","
        << profile.callback_total_us << ","
        << profile.wait_total_us << ","
        << (routing_mode == RoutingMode::COST_MODEL ? "cost_model" : "fixed_threshold") << ","
        << cost_model_config.seq_bandwidth_mbps << ","
        << cost_model_config.rand_bandwidth_mbps << ","
        << cost_model_config.alpha << ","
        << (profile.alpha_short_circuited ? 1 : 0) << ","
        << (profile.routing_used_cost_model ? 1 : 0) << ","
        << profile.cs_estimate_ms << ","
        << profile.cr_estimate_ms << ","
        << profile.sseq_bytes << ","
        << profile.sran_bytes << "\n";
 
    std::cout << "Appended to: " << output_path << "\n";
}

// ============================================================
// benchmark-snapshot-multiround 模式：验证跨轮次缓存持久化 + 后续 TAC 消融实验的驱动入口
// ============================================================
//
// 和 run_benchmark_snapshot 的核心区别：ChunkManager/QueryEngine 只构造一次，
// 循环内只调用 cm.reset_stats()（只清计数器，不清缓存内容）+ get_graph_snapshot，
// 这样才能观测到"后一轮命中前一轮加载过的 chunk"这件事——这是 TAC 存在的前提，
// 没有这个前提，跨轮淘汰策略无从谈起。
//
// 时间窗口 [t_start, t_end) 全程固定不变（等价于从时态图里切出一段静态快照，
// 在这段快照上跑不同轮次的迭代算法），每一轮唯一变化的是 active_nodes。
//
// active_nodes 来源：--active-nodes-dir 下的 round_0.txt, round_1.txt, ...
// round_{num_rounds-1}.txt，由 Python 端的算法生成器（PageRank-delta / 
// k-core 分层）预先产出，C++ 端只负责按顺序读取、喂给 get_graph_snapshot、
// 测代价，不在内部模拟任何收缩逻辑。
//
// 用法示例：
//   ./temporal_storage benchmark-snapshot-multiround \
//       --storage-dir storage_wiki_temporal \
//       --t-start 1082000000 --t-end 1090000000 \
//       --active-nodes-dir ./active_nodes_out/pagerank_trial0 \
//       --num-rounds 12 \
//       --cache-size 256 \
//       --label pagerank_trial0_temporal \
//       --output results/q3_multiround.csv

void run_benchmark_snapshot_multiround(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    int cache_size           = args.get_int("--cache-size", 32);
    long long t_start        = args.get_ll("--t-start", 0);
    long long t_end          = args.get_ll("--t-end", 0);
    size_t scan_buffer_size  = static_cast<size_t>(args.get_int("--scan-buffer-size", 64));
    float density_threshold  = static_cast<float>(std::stod(args.get("--density-threshold", "0.3")));
    std::string active_nodes_dir = args.get("--active-nodes-dir", "");
    int num_rounds            = args.get_int("--num-rounds", 0);
    std::string label        = args.get("--label", storage_dir);
    std::string output_path  = args.get("--output", "results/q3_multiround.csv");
    bool enable_prefetch      = args.get_int("--enable-prefetch", 1) != 0;
    bool enable_chunk_header_filter = args.get_int("--enable-chunk-header-filter", 0) != 0;
    bool verbose_profile      = args.get_int("--verbose-profile", 0) != 0;
    std::string cache_policy_name = args.get("--cache-policy", "lru");
    int  tac_sample_step = args.get_int("--tac-sample-step", 256);
    bool tac_enable_decay = args.get_int("--tac-enable-decay", 1) != 0;

    if(cache_policy_name == "tac_nodecay") {
        cache_policy_name = "tac";
        tac_enable_decay = false;
    }

    // 同 run_benchmark_snapshot：cost_model 模式下 density_threshold 被忽略。
    RoutingMode routing_mode = parse_routing_mode(args.get("--routing-mode", "cost_model"));
    CostModelConfig cost_model_config = make_cost_model_config(args);

    if (t_end <= t_start) {
        std::cerr << "Missing or invalid --t-start/--t-end (require t_end > t_start)\n";
        return;
    }
    if (active_nodes_dir.empty() || num_rounds <= 0) {
        std::cerr << "Missing --active-nodes-dir or --num-rounds\n";
        return;
    }

    // --- 只加载一次：meta / 索引 ---
    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    std::unique_ptr<CachePolicy> cache_policy;
    TACPolicy* tac_diag_ptr = nullptr;
    if (cache_policy_name == "lru") {
        cache_policy = std::make_unique<LRUPolicy>();
    } else if (cache_policy_name == "fifo") {
        cache_policy = std::make_unique<FIFOPolicy>();
    } else if (cache_policy_name == "chunkgraph") {
        auto hs_map = load_chunk_structural_hotness(storage_dir, meta.total_chunks);
        cache_policy = std::make_unique<ChunkGraphPolicy>(hs_map, meta.total_chunks, 0.5);
    } else if (cache_policy_name == "aep") {
        cache_policy = std::make_unique<AEPPolicy>(meta.total_chunks);
    } else if (cache_policy_name == "tac") {
        auto tac = std::make_unique<TACPolicy>(v_index, meta.num_vertices, meta.total_chunks, cache_size, tac_sample_step, tac_enable_decay);
        tac_diag_ptr = tac.get();
        cache_policy = std::move(tac);
    } else {
        std::cerr << "Unknown --cache-policy: " << cache_policy_name << " (expected lru|fifo|chunkgraph|aep|tac)\n";
        return;
    }

    // --- 只构造一次：这是本函数与 run_benchmark_snapshot 唯一的本质区别 ---
    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, cache_size);
    cm.set_cache_policy(cache_policy.get());
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);

    std::cout << "Loaded storage: " << storage_dir
              << "  windows=" << tw_dir.size()
              << "  chunks=" << cm.total_chunks()
              << "  cache_size=" << cache_size << "\n";

    std::filesystem::create_directories(std::filesystem::path(output_path).parent_path());
    bool write_header = !std::filesystem::exists(output_path);
    std::ofstream out(output_path, std::ios::app);
    if (write_header) {
        out << "label,round,active_node_count,num_vertices,density,"
               "chunk_reads,cache_hits,bytes_read,edges_scanned,elapsed_us,"
               "used_sparse_filter,candidate_build_us,"
               "routing_mode,seq_bandwidth_mbps,rand_bandwidth_mbps,cost_model_alpha,"
               "alpha_short_circuited,routing_used_cost_model,cs_estimate_ms,cr_estimate_ms,"
               "sseq_bytes,sran_bytes\n"; // 新增 10 列
    }

    for (int round = 0; round < num_rounds; ++round) {
        std::string fpath = (std::filesystem::path(active_nodes_dir) /
                              ("round_" + std::to_string(round) + ".txt")).string();
        std::ifstream in(fpath);
        if (!in) {
            std::cerr << "  [round " << round << "] Missing file: " << fpath
                      << "，跳过\n";
            continue;
        }
        std::vector<int> active_nodes;
        int v;
        while (in >> v) active_nodes.push_back(v);

        double density = (meta.num_vertices > 0)
            ? static_cast<double>(active_nodes.size()) / static_cast<double>(meta.num_vertices)
            : 0.0;

        // 只清计数器，不清缓存内容——这是能否观测到"跨轮复用"的关键
        cm.reset_stats();

        long long total_edges = 0;
        SnapshotProfile profile;
        auto t0 = std::chrono::high_resolution_clock::now();
        query.get_graph_snapshot(
            t_start, t_end,
            [&](const std::vector<Edge>& batch) {
                total_edges += static_cast<long long>(batch.size());
            },
            &active_nodes,
            density_threshold,
            scan_buffer_size,
            enable_prefetch,
            verbose_profile,
            &profile,
            routing_mode,
            cost_model_config,
            enable_chunk_header_filter);
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::high_resolution_clock::now() - t0).count();

        long long chunk_reads = cm.total_chunk_reads();
        long long cache_hits  = cm.cache_hits();
        long long bytes_read  = static_cast<long long>(cm.total_bytes_read());

        std::cout << "  [round " << round << "] active=" << active_nodes.size()
                  << " density=" << density
                  << " chunk_reads=" << chunk_reads
                  << " cache_hits=" << cache_hits
                  << " bytes_read=" << bytes_read
                  << " elapsed_us=" << us << "\n";

        if (routing_mode == RoutingMode::COST_MODEL) {
            std::cout << "    [cost_model] alpha_short_circuited=" << (profile.alpha_short_circuited ? "true" : "false")
                      << " cs_estimate_ms=" << profile.cs_estimate_ms
                      << " cr_estimate_ms=" << profile.cr_estimate_ms
                      << " sseq_bytes=" << profile.sseq_bytes
                      << " sran_bytes=" << profile.sran_bytes << "\n";
        }

        std::cout << "  cache_resident=" << cm.cache_size_used() << "\n";

        out << label << "," << round << "," << active_nodes.size() << ","
            << meta.num_vertices << "," << density << ","
            << chunk_reads << "," << cache_hits << "," << bytes_read << ","
            << total_edges << "," << us << ","
            << (profile.used_sparse_filter ? 1 : 0) << ","
            << profile.candidate_build_us << ","
            << (routing_mode == RoutingMode::COST_MODEL ? "cost_model" : "fixed_threshold") << ","
            << cost_model_config.seq_bandwidth_mbps << ","
            << cost_model_config.rand_bandwidth_mbps << ","
            << cost_model_config.alpha << ","
            << (profile.alpha_short_circuited ? 1 : 0) << ","
            << (profile.routing_used_cost_model ? 1 : 0) << ","
            << profile.cs_estimate_ms << ","
            << profile.cr_estimate_ms << ","
            << profile.sseq_bytes << ","
            << profile.sran_bytes << "\n";
        out.flush();
    }

    if (tac_diag_ptr) {
        std::cout << "[TAC diag] total_victim_calls=" << tac_diag_ptr->total_victim_calls()
                  << "  proximity_scoring_skipped_calls=" << tac_diag_ptr->proximity_scoring_skipped_calls()
                  << "  scored_chunks=" << tac_diag_ptr->proximity_chunks_count()
                  << "  sample_step=" << tac_diag_ptr->sample_step() << "\n";
    }
    
    std::cout << "Appended to: " << output_path << "\n";
}

// ============================================================
// export-edges 模式：把某个时间窗口内的全图边（内部 ID）导出成纯文本，
// 供 Python 端在真实图上离线跑 PageRank-delta / K-core 分层生成器使用。
// ============================================================
//
// 直接复用 QueryEngine::get_graph_snapshot 的全量扫描路径（active_nodes=nullptr），
// 不做任何过滤，把 [t_start, t_end) 内所有边按 "src dst timestamp" 一行一条写入
// --output 指定的文本文件。边全部使用系统内部 ID——这正是我们需要的：Python 端
// 生成的 round_N.txt 里的 active_nodes 也必须是内部 ID，才能直接喂给
// benchmark-snapshot-multiround，不需要经过 id_map.bin 反查原始数据集 ID。
//
// 用法：
//   ./temporal_storage export-edges \
//       --storage-dir storage_wiki_smoke \
//       --t-start 999130846 --t-end 1199614728 \
//       --output edges_internal.txt
void run_export_edges(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    long long t_start = args.get_ll("--t-start", 0);
    long long t_end   = args.get_ll("--t-end", 0);
    std::string output_path = args.get("--output", "edges_internal.txt");
    int cache_size = args.get_int("--cache-size", 256);

    if (t_end <= t_start) {
        std::cerr << "Missing or invalid --t-start/--t-end (require t_end > t_start)\n";
        return;
    }

    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    // 一次性全量顺序导出，不需要任何缓存替换策略参与决策，用默认 LRU 即可
    // （cache_size 只影响导出过程中的临时缓存，不影响导出内容本身）。
    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, cache_size);
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);

    std::filesystem::path out_path(output_path);
    if (!out_path.parent_path().empty()) {
        std::filesystem::create_directories(out_path.parent_path());
    }
    std::ofstream out(output_path, std::ios::trunc);
    if (!out) {
        std::cerr << "Failed to open --output for writing: " << output_path << "\n";
        return;
    }

    long long total_edges = 0;
    query.get_graph_snapshot(
        t_start, t_end,
        [&](const std::vector<Edge>& batch) {
            for (const auto& e : batch) {
                out << e.src << ' ' << e.dst << ' ' << e.timestamp << '\n';
            }
            total_edges += static_cast<long long>(batch.size());
        },
        nullptr,   // active_nodes：全量扫描
        0.3f,
        64,        // scan_buffer_size：一次性导出任务，用默认值即可
        true,      // enable_prefetch
        false,     // verbose_profile
        nullptr);

    out.close();
    std::cout << "Exported " << total_edges << " edges (internal IDs) to " << output_path << "\n";
    std::cout << "num_vertices=" << meta.num_vertices
              << "  t_start=" << t_start << "  t_end=" << t_end << "\n";
}

void run_pick_sssp_source(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    long long t_start = args.get_ll("--t-start", 0);
    long long t_end   = args.get_ll("--t-end", 0);

    if (t_end <= t_start) {
        std::cerr << "Missing or invalid --t-start/--t-end (require t_end > t_start)\n";
        return;
    }

    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, 0);
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);

    std::vector<int> outdeg(std::max(0, meta.num_vertices), 0);
    query.get_graph_snapshot(
        t_start, t_end,
        [&](const std::vector<Edge>& batch) {
            for (const auto& e : batch) {
                if (e.src >= 0 && e.src < meta.num_vertices) {
                    ++outdeg[e.src];
                }
            }
        },
        nullptr, 0.3f, 64, true, false, nullptr,
        RoutingMode::FIXED_THRESHOLD, CostModelConfig(), true);

    int best_u = -1;
    int best_deg = 0;
    for (int u = 0; u < meta.num_vertices; ++u) {
        if (outdeg[u] > best_deg) {
            best_deg = outdeg[u];
            best_u = u;
        }
    }
    std::cout << "SSSP_SOURCE " << best_u << " " << best_deg << "\n";
}

// ============================================================
// benchmark-q3-online 模式：真在线端到端算法驱动（PageRank / SSSP）
// ============================================================
//
// 和 benchmark-snapshot-multiround 的本质区别：那个命令的每一轮
// active_nodes 必须提前以 round_*.txt 的形式全部生成好，没法支持
// "下一轮活跃集合依赖当前轮 get_graph_snapshot 真实返回了什么边"这种
// 真正交互式的驱动。这里状态（PageRank 的 score/delta，SSSP 的
// dist/visited）在同一进程内跨轮持久，每一轮都真的调一次
// get_graph_snapshot，用返回的边更新算法状态，再决定下一轮的
// active_nodes——是真正的"在线"，不是离线预计算轨迹后拿去测I/O。
//
// 具体的算法状态与收敛逻辑不在这里，委托给 Q3Algorithm 的具体实现
// （workloads/pagerank_online.h、workloads/sssp_online.h）。这个函数
// 只负责："跟 QueryEngine/ChunkManager/CachePolicy 打交道的通用部分"——
// 加载 meta/索引、按 --cache-policy 构造策略、按 --routing-mode 构造
// 代价模型配置、跑轮次循环、写 CSV。新增一种算法只需要新写一个实现
// Q3Algorithm 接口的类，不需要碰这个函数本身。
//
// 用法示例：
//   ./temporal_storage benchmark-q3-online \
//       --storage-dir storage_wiki_t_bfds --cache-size 4096 \
//       --t-start 999000000 --t-end 1200000000 \
//       --algorithm pagerank --damping 0.85 --eps-frac 1.0 --max-rounds 60 \
//       --cache-policy tac --tac-sample-step 32 \
//       --routing-mode cost_model --seq-bandwidth 3000 --rand-bandwidth 60 \
//       --cost-model-alpha 0.05 \
//       --label wiki_tbfds_tac_pagerank --output results/q3_online.csv
//
//   ./temporal_storage benchmark-q3-online \
//       --storage-dir storage_wiki_t_bfds --cache-size 4096 \
//       --t-start 999000000 --t-end 1200000000 \
//       --algorithm sssp --sssp-source 42 --max-rounds 20 \
//       --cache-policy lru \
//       --label wiki_tbfds_lru_sssp --output results/q3_online.csv
void run_benchmark_q3_online(const ArgParser& args) {
    std::string storage_dir = args.get("--storage-dir", "storage_files");
    int cache_size            = args.get_int("--cache-size", 32);
    long long t_start         = args.get_ll("--t-start", 0);
    long long t_end           = args.get_ll("--t-end", 0);
    size_t scan_buffer_size   = static_cast<size_t>(args.get_int("--scan-buffer-size", 64));
    float density_threshold   = static_cast<float>(std::stod(args.get("--density-threshold", "0.3")));
    bool enable_prefetch      = args.get_int("--enable-prefetch", 1) != 0;
    // bool enable_chunk_header_filter = args.get_int("--enable-chunk-header-filter", 0) != 0;默认开启算了
    std::string label         = args.get("--label", storage_dir);
    std::string output_path   = args.get("--output", "results/q3_online.csv");
    int max_rounds            = args.get_int("--max-rounds", 50);
    std::string algorithm     = args.get("--algorithm", "pagerank");

    std::string cache_policy_name = args.get("--cache-policy", "lru");
    int  tac_sample_step = args.get_int("--tac-sample-step", 256);
    bool tac_enable_decay = args.get_int("--tac-enable-decay", 1) != 0;

    if(cache_policy_name == "tac_nodecay") {
        cache_policy_name = "tac";
        tac_enable_decay = false;
    }

    RoutingMode routing_mode = parse_routing_mode(args.get("--routing-mode", "cost_model"));
    CostModelConfig cost_model_config = make_cost_model_config(args);

    if (t_end <= t_start) {
        std::cerr << "Missing or invalid --t-start/--t-end (require t_end > t_start)\n";
        return;
    }

    StorageMeta meta;
    try {
        meta.load(index_path(storage_dir, "storage_meta.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load meta: " << e.what() << "\n"; return;
    }

    TimeWindowDirectory tw_dir;
    VertexSparseIndex v_index;
    try {
        tw_dir.load(index_path(storage_dir, "time_window_directory.bin"));
        v_index.load(index_path(storage_dir, "vertex_sparse_index.bin"));
    } catch (const std::exception& e) {
        std::cerr << "Failed to load index: " << e.what() << "\n"; return;
    }

    ChunkManager cm(storage_dir, meta.edges_per_chunk, false, cache_size);

    std::unique_ptr<CachePolicy> cache_policy;
    if (cache_policy_name == "lru") {
        cache_policy = std::make_unique<LRUPolicy>();
    } else if (cache_policy_name == "fifo") {
        cache_policy = std::make_unique<FIFOPolicy>();
    } else if (cache_policy_name == "chunkgraph") {
        auto hs_map = load_chunk_structural_hotness(storage_dir, meta.total_chunks);
        cache_policy = std::make_unique<ChunkGraphPolicy>(hs_map, meta.total_chunks, 0.5);
    } else if (cache_policy_name == "aep") {
        cache_policy = std::make_unique<AEPPolicy>(meta.total_chunks);
    } else if (cache_policy_name == "tac") {
        cache_policy = std::make_unique<TACPolicy>(
            v_index, meta.num_vertices, meta.total_chunks, cache_size, tac_sample_step, tac_enable_decay);
    } else {
        std::cerr << "Unknown --cache-policy: " << cache_policy_name << " (expected lru|fifo|chunkgraph|aep|tac)\n";
        return;
    }

    cm.set_cache_policy(cache_policy.get());
    QueryEngine query(cm, tw_dir, v_index, meta.num_vertices);

    // ---- 构造算法实例 ----
    std::unique_ptr<Q3Algorithm> algo;
    if (algorithm == "pagerank") {
        double damping  = std::stod(args.get("--damping", "0.85"));
        double eps_frac = std::stod(args.get("--eps-frac", "1.0"));
        double eps      = eps_frac / static_cast<double>(std::max(1, meta.num_vertices));
        algo = std::make_unique<PageRankOnline>(meta.num_vertices, damping, eps);
    } else if (algorithm == "sssp") {
        int source = args.get_int("--sssp-source", 0);
        algo = std::make_unique<SsspOnline>(meta.num_vertices, source);
    } else {
        std::cerr << "Unknown --algorithm: " << algorithm << " (expected pagerank|sssp)\n";
        return;
    }

    std::filesystem::create_directories(std::filesystem::path(output_path).parent_path());
    bool write_header = !std::filesystem::exists(output_path);
    std::ofstream out(output_path, std::ios::app);
    if (write_header) {
        out << "label,algorithm,round,is_setup,active_node_count,num_vertices,density,"
               "chunk_reads,cache_hits,bytes_read,edges_scanned,elapsed_us,"
               "storage_retrieval_us,read_total_us,callback_total_us,candidate_build_us,"
               "used_sparse_filter,wait_total_us,diagnostic_value,"
               // 260822 新增两列：policy->select_victim()/on_active_stats() 各自
               // 在本轮累计花了多少微秒（LRU/FIFO 恒为 0，见 cache_policy.h 的
               // diag_victim_select_us/diag_active_stats_us 默认实现）。
               "policy_victim_select_us,policy_active_stats_us,"
               "routing_mode,seq_bandwidth_mbps,rand_bandwidth_mbps,cost_model_alpha,"
               "alpha_short_circuited,routing_used_cost_model,cs_estimate_ms,cr_estimate_ms,"
               "sseq_bytes,sran_bytes\n";
    }

    auto emit_row = [&](int round, bool is_setup, size_t active_count, long long edges_scanned,
                         long long us, long long storage_retrieval_us,
                         long long chunk_reads, long long cache_hits,
                         long long bytes_read, const SnapshotProfile& profile,
                         long long policy_victim_select_us, long long policy_active_stats_us) {
        double density = (meta.num_vertices > 0)
            ? static_cast<double>(active_count) / static_cast<double>(meta.num_vertices)
            : 0.0;

        out << label << "," << algorithm << "," << round << "," << (is_setup ? 1 : 0) << ","
            << active_count << "," << meta.num_vertices << "," << density << ","
            << chunk_reads << "," << cache_hits << "," << bytes_read << ","
            << edges_scanned << "," << us << ","
            << storage_retrieval_us << ","
            << profile.read_total_us << ","
            << profile.callback_total_us << ","
            << profile.candidate_build_us << ","
            << (profile.used_sparse_filter ? 1 : 0) << ","
            << profile.wait_total_us << ","
            << algo->diagnostic_value() << ","
            << policy_victim_select_us << ","
            << policy_active_stats_us << ","
            << (routing_mode == RoutingMode::COST_MODEL ? "cost_model" : "fixed_threshold") << ","
            << cost_model_config.seq_bandwidth_mbps << ","
            << cost_model_config.rand_bandwidth_mbps << ","
            << cost_model_config.alpha << ","
            << (profile.alpha_short_circuited ? 1 : 0) << ","
            << (profile.routing_used_cost_model ? 1 : 0) << ","
            << profile.cs_estimate_ms << ","
            << profile.cr_estimate_ms << ","
            << profile.sseq_bytes << ","
            << profile.sran_bytes << "\n";
        out.flush();
    };

    // ---- 可选：Setup 全量扫描（如 PageRank 统计各顶点出度）----
    // 使用独立临时 ChunkManager（cache_size=0），避免污染正式轮次的冷启动缓存状态
    if (algo->needs_setup_scan()) {
        ChunkManager setup_cm(storage_dir, meta.edges_per_chunk, false, 0);
        QueryEngine setup_query(setup_cm, tw_dir, v_index, meta.num_vertices);
        SnapshotProfile setup_profile;
        long long setup_edges = 0;

        auto st0 = std::chrono::high_resolution_clock::now();
        setup_query.get_graph_snapshot(
            t_start, t_end,
            [&](const std::vector<Edge>& batch) {
                setup_edges += static_cast<long long>(batch.size());
                algo->on_setup_batch(batch);
            },
            nullptr, density_threshold, scan_buffer_size, enable_prefetch, true /* verbose_profile */, &setup_profile,
            routing_mode, cost_model_config, true /* enable_chunk_header_filter */);
        auto setup_us = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::high_resolution_clock::now() - st0).count();

        long long setup_reads   = setup_cm.total_chunk_reads();
        long long setup_hits    = setup_cm.cache_hits();
        long long setup_bytes   = static_cast<long long>(setup_cm.total_bytes_read());
        long long setup_stor_us = std::max(0LL, setup_us - static_cast<long long>(setup_profile.callback_total_us));

        std::cout << "  [setup_scan] chunk_reads=" << setup_reads
                  << " bytes_read=" << setup_bytes
                  << " storage_us=" << setup_stor_us
                  << " total_us=" << setup_us << "\n";

        emit_row(-1, true, meta.num_vertices, setup_edges, setup_us, setup_stor_us,
                 setup_reads, setup_hits, setup_bytes, setup_profile, 0, 0);
    }

    // ---- 正式轮次 ----
    std::vector<int> active = algo->initial_active_nodes();
    int round = 0;
    while (!active.empty() && round < max_rounds) {
        size_t active_count = active.size();
        cm.reset_stats();
        long long edges_scanned = 0;
        SnapshotProfile profile;

        auto t0 = std::chrono::high_resolution_clock::now();
        algo->begin_round(active);
        std::unordered_set<int> active_set(active.begin(), active.end());

        auto snap_t0 = std::chrono::high_resolution_clock::now();
        query.get_graph_snapshot(
            t_start, t_end,
            [&](const std::vector<Edge>& batch) {
                edges_scanned += static_cast<long long>(batch.size());
                algo->on_batch(batch, active_set);
            },
            &active, density_threshold, scan_buffer_size, enable_prefetch, true /* verbose_profile */, &profile,
            routing_mode, cost_model_config, true/*enable_chunk_header_filter*/);
        auto snap_us = std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::high_resolution_clock::now() - snap_t0).count();

        long long chunk_reads = cm.total_chunk_reads();
        long long cache_hits  = cm.cache_hits();
        long long bytes_read  = static_cast<long long>(cm.total_bytes_read());

        active = algo->finalize_round();
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::high_resolution_clock::now() - t0).count();

        long long storage_us = std::max(0LL, snap_us - static_cast<long long>(profile.callback_total_us));

        long long policy_victim_us = cache_policy->diag_victim_select_us();
        long long policy_active_us = cache_policy->diag_active_stats_us();
        cache_policy->diag_reset_timers();

        std::cout << "  [round " << round << "] active=" << active_count
                  << " chunk_reads=" << chunk_reads << " cache_hits=" << cache_hits
                  << " bytes_read=" << bytes_read
                  << " storage_us=" << storage_us
                  << " policy_victim_us=" << policy_victim_us
                  << " policy_active_us=" << policy_active_us
                  << " total_us=" << us << "\n";

        emit_row(round, false, active_count, edges_scanned, us, storage_us,
                 chunk_reads, cache_hits, bytes_read, profile,
                 policy_victim_us, policy_active_us);

        ++round;
    }

    std::cout << "Converged/stopped after " << round << " rounds. Appended to: "
              << output_path << "\n";
}

} // namespace

// ============================================================
// main
// ============================================================

int main(int argc, char** argv) {
    if (argc < 2) { print_usage(); return 1; }

    std::string command = argv[1];
    ArgParser args(argc - 2, argv + 2);

    if      (command == "ingest")    run_ingest(args);
    else if (command == "ingest-stream") run_ingest_stream(args);
    else if (command == "test-delete") run_test_delete(args);
    else if (command == "query")     run_query(args);
    else if (command == "benchmark") run_benchmark(args);
    else if (command == "benchmark-query") run_benchmark_query(args);
    else if (command == "benchmark-multihop") run_benchmark_multihop(args);
    else if (command == "benchmark-snapshot") run_benchmark_snapshot(args);
    else if (command == "benchmark-snapshot-multiround") run_benchmark_snapshot_multiround(args);
    else if (command == "benchmark-q3-online") run_benchmark_q3_online(args);
    else if (command == "export-edges") run_export_edges(args);
    else if (command == "pick-sssp-source") run_pick_sssp_source(args);
    else if (command == "gen-queries") run_gen_queries(args);
    else { print_usage(); return 1; }

    return 0;
}