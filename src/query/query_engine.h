#pragma once

#include <cstdint>
#include <vector>
#include <functional>

#include "graph/temporal_graph.h"
#include "index/time_window_directory.h"
#include "index/vertex_sparse_index.h"
#include "storage/chunk_manager.h"

// ============================================================
// Q3 路由模式：决定 ρ 阈值判断走"写死常数"还是"动态代价模型"
// ============================================================
//
// FIXED_THRESHOLD：现有行为，density < density_threshold 就走稀疏，
//   否则全量。完全不变，向后兼容，是所有旧调用方式的默认行为。
//
// COST_MODEL：每轮动态比较 Cr_ours（稀疏路径预估耗时）与 Cs_ours
//   （全量路径预估耗时），谁小选谁；参考 GraphSD（ICPP'22）4.1 节的
//   代价模型思路，去掉了原文里针对顶点值读写的 |V|×N 项——本系统的
//   Q3 只流式吐边给调用方回调，不持久化顶点状态，那部分 I/O 不存在。
enum class RoutingMode {
    FIXED_THRESHOLD,
    COST_MODEL,
};

// COST_MODEL 模式使用的代价模型参数。
//
// seq_bandwidth_mbps / rand_bandwidth_mbps：即 Cr/Cs 公式里的 Bsr / Brr，
//   单位 MB/s。决策只取决于这两者的比值，不取决于绝对值，来自对目标
//   存储介质的实测（参考 measure_bandwidth.sh），不是编译期常量。
//
// alpha：短路密度阈值。active_nodes 占比超过 alpha 时，直接判定全量
//   更划算，跳过 candidate_chunks 构建，省掉遍历 active_nodes 逐个查
//   VertexSparseIndex 的开销——这部分开销在"显然该走全量"的轮次里是
//   纯浪费。参考 HUS-Graph（TPDS'20）3.7 节的做法，该文献把这个阈值
//   经验设成全部顶点的 5%；具体数值要基于自己的实测数据校准，不能照搬。
struct CostModelConfig {
    float seq_bandwidth_mbps = 500.0f;
    float rand_bandwidth_mbps = 50.0f;
    float alpha = 0.05f;
};

struct SnapshotProfile {
    bool used_sparse_filter = false;
    size_t candidate_chunk_count = 0;
    long long candidate_build_us = 0;
    long long read_total_us = 0;
    long long callback_total_us = 0;
    long long wait_total_us = 0;

    // ---- COST_MODEL 路由诊断字段 ----
    // routing_mode == FIXED_THRESHOLD 时，这几个字段全部保持默认值，不生效。
    bool routing_used_cost_model = false;  // 本次是否真的跑了 Cr/Cs 精细比较
                                            // （false 可能是因为走的是 FIXED_THRESHOLD，
                                            //  也可能是因为被 alpha 短路掉了，两种情况
                                            //  靠下面 alpha_short_circuited 区分）
    bool alpha_short_circuited = false;    // 是否被 alpha 短路（active_nodes 占比超过
                                            // alpha，直接判全量，未构建 candidate_chunks）
    double cs_estimate_ms = 0.0;           // Cs_ours 估算耗时（毫秒）
    double cr_estimate_ms = 0.0;           // Cr_ours 估算耗时（毫秒），只有真正跑了
                                            // 精细比较（routing_used_cost_model==true）
                                            // 才有意义
    int64_t sseq_bytes = 0;                // 候选 chunk 中可顺序读部分的字节数
    int64_t sran_bytes = 0;                // 候选 chunk 中只能随机读部分的字节数
};

class QueryEngine {
public:
    QueryEngine(ChunkManager& cm,
                const TimeWindowDirectory& tw_dir,
                const VertexSparseIndex& v_index,
                int num_vertices = -1);

    std::vector<Edge> get_edges(int u, long long t_start, long long t_end);
    std::vector<int> get_neighbors(int u, long long t_start, long long t_end);
    std::vector<Edge> get_next_active_edges(int u, long long t_current);
    // 新增独立接口：带时间上界约束的时态扩展，利用 tw_directory_ 进行精确窗口剪枝
    std::vector<Edge> get_next_active_edges_bounded(int u, long long t_current, long long t_max);
    // Q3：全局时间窗口扫描（流式接口）
    //
    // - active_nodes == nullptr：全量扫描，按 window 顺序批量顺序读取所有 chunk。
    //   行为与旧的 vector<Edge> 返回版本完全一致，只是边以批次流式交付给 callback，
    //   而不是一次性物化在内存里。
    // - active_nodes != nullptr 且 (active_nodes->size() / num_vertices) < density_threshold：
    //   走稀疏过滤路径，只读候选 chunk（通过节点级稀疏索引定位）。
    // - active_nodes != nullptr 但密度达到/超过 density_threshold，或 num_vertices 未知（<=0）：
    //   退化为全量扫描（保守默认，避免在信息不足时做出错误的稀疏决策）。
    //
    // scan_buffer_size：每次 read_chunks_sequential 合并读取的最大 chunk 数（物理 I/O 批次大小）。
    // 每个批次经时间范围过滤后立即通过 callback 交付给上层；callback 返回后该批次内存释放，
    // 不进入 LRU 缓存（Q3 的顺序一次性访问模式不适合污染缓存）。
    //
    // enable_prefetch（默认 true）：双缓冲预取开关，供实验 ablation 使用。
    //   true  —— 常驻一个后台线程（整个扫描过程只创建一次，不是每个 batch 建一次），
    //            用 condition_variable 做单槽生产者-消费者同步：后台线程预取下一批，
    //            前台同时处理当前批（重叠执行）。
    //            [2026-07 修订] 早期实现是每个 batch 调一次 std::async，实测发现
    //            ~29 次线程创建/销毁的固定开销本身就有几百毫秒量级（Linux 上
    //            pthread_create + future/promise 内部的堆分配 + 锁不是免费的），
    //            在 callback 计算量很小时会完全吃掉甚至反超双缓冲省下来的 I/O
    //            等待时间。换成常驻线程后，这部分固定开销从 O(batch 数) 降到 O(1)。
    //   false —— 严格串行：读完这批 -> callback 处理这批 -> 再读下一批，不起后台线程。
    //   两条路径共用同一套批次规划（batches 的划分方式完全一致，scan_buffer_size 的
    //   "合并读"效果两边一样），唯一区别是"读下一批"与"处理当前批"是否重叠执行。
    //
    // verbose_profile（默认 false）：打印 read_batch()/callback() 各自累计耗时，
    //   以及 enable_prefetch=true 时主线程等待预取结果的累计耗时，用于诊断双缓冲
    //   是否真的把 I/O 藏起来了。默认关闭——这个函数在 run_benchmark/
    //   run_benchmark_query 里是在跑上百次的循环内被调用的，无条件打印既刷屏
    //   又会因为 cout 本身的开销污染被测的耗时，只在需要诊断时（比如
    //   benchmark-snapshot --verbose-profile）显式打开。
    // routing_mode / cost_model_config：新增的两个尾参，都有默认值
    // （FIXED_THRESHOLD / 默认 CostModelConfig），旧调用方式不传这两个
    // 参数时行为与升级前完全一致。只有显式传 RoutingMode::COST_MODEL
    // 才会启用 Cr_ours/Cs_ours 动态比较，此时 density_threshold 参数
    // 被忽略（判断依据换成了代价模型 + alpha 短路，不再是这个写死常数）。
    void get_graph_snapshot(
        long long t_start,
        long long t_end,
        std::function<void(const std::vector<Edge>&)> callback,
        const std::vector<int>* active_nodes = nullptr,
        float density_threshold = 0.3f,
        size_t scan_buffer_size = 64,
        bool enable_prefetch = true,
        bool verbose_profile = false,
        SnapshotProfile* profile_out = nullptr,
        RoutingMode routing_mode = RoutingMode::FIXED_THRESHOLD,
        const CostModelConfig& cost_model_config = CostModelConfig(),
        bool enable_chunk_header_filter = false);

private:
    ChunkManager& chunk_manager_;
    const TimeWindowDirectory& tw_directory_;
    const VertexSparseIndex& vertex_index_;
    int num_vertices_ = -1;
};