#pragma once
#include "graph/temporal_graph.h"
#include <vector>

/**
 * CausalBFDS v2 —— 有界指数衰减版
 *
 * 背景：
 *   原始 CausalBFDS 用线性无界衰减
 *       causal_score(u) = Σ (t_end - t)   对 u 的每条出边 (u,v,t)
 *   作为打分依据。问题在于单条边的贡献随窗口跨度线性增长、没有上限——
 *   窗口越大，一条足够早的边就能产生任意大的分数，压过所有真正活跃
 *   （多出边）的节点。这正是 buffer 从 500k 增到 2M 时 causal 方法
 *   相对 static 单调变差的根因（无界打分随窗口/buffer变大而失衡）。
 *
 * v2 唯一改动：
 *   把打分函数从线性无界换成有界指数衰减：
 *       τ = (t - window_t_start) / window_span  ∈ [0, 1]
 *       causal_score(u) = Σ exp(-lambda * τ)    对 u 的每条出边
 *   单条边的最大贡献被封顶在 1.0（发生在窗口最早时刻 τ=0），不再随
 *   窗口跨度增长。只要一个节点有足够多的出边，量（活跃度）就总能
 *   压过单条早期边的资历优势——这是与原版最本质、也是唯一的区别。
 *
 *   打分方向保持不变：仍然只统计 src 自身的出边（out-degree /
 *   传播潜力方向），这一点已经由你自己的 2×2 消融实验确认过，本
 *   版本不改变方向，只修补"无界"这一个具体问题。
 *
 * 新增：enforce_temporal_constraint 开关
 *   "BFS遍历是否强制时间单调"和"打分是否时间衰减"是两个独立的设计维度，
 *   之前版本一直把它们耦合在一起（继承自最早时态BFS的定义）。实测发现
 *   前者才是导致 causal 系列在部分数据集上不如 static_bfds 的主因——
 *   约束越强，可扩展边越少，BFS树越容易碎成小块，反而破坏物理布局想要
 *   的大块连续簇，这与打分函数是否时间衰减无关。该开关让"时态感知"完全
 *   体现在打分函数（src出边+时间衰减）上，遍历规则可以选择不受时间约束。
 *
 * 与 Temporal PageRank 无关：
 *   不使用它的 r/s 累积机制，没有"接收/传入质量"的语义，纯粹是对
 *   原始 CausalBFDS 打分函数的直接修补，不是 TPR 的变体，也不依赖
 *   它的收敛性质。
 *
 * 时态 BFS 主体逻辑（时间单调递增约束 e.timestamp > t_current、
 * root 选择、剩余<=10%时的 tail 追加处理）与原始 causal_bfds.cpp
 * 完全一致，只替换了打分函数本身。
 *
 * 本文件同时提供两套接口：
 *   - compute_ordering()：静态方法，无跨窗口记忆，每次独立计算（原有）
 *   - CausalBFDS_V2 实例 + compute_ordering_persistent()：跨窗口持久化
 *     版本，分数按 gamma 衰减后累积，见下方类内注释
 */
class CausalBFDS_V2 {
public:
    /**
     * @param window_edges    该时间窗口内的所有边，需已按 timestamp 升序排列
     * @param num_vertices    图的总节点数（用于分配 ordering 数组）
     * @param window_t_start  该窗口的起始时间戳
     * @param lambda          衰减速率，作用在归一化时间 τ 上：
     *                        weight(τ) = exp(-lambda * τ)
     *                        - lambda 越大：早期边权重优势越大，越接近原线性版本的行为
     *                        - lambda 越小：权重曲线越平，越接近"纯出度计数、不看时间"
     *                        默认 3.0，建议用 chunk_reads/benchmark-multihop
     *                        做敏感性扫描定案。
     * @param use_local_sort  true：每层扩展完立即局部排序（默认，与原版一致）
     *                        false：整层扩展完再统一排序（消融对比用）
     * @param enforce_temporal_constraint
     *                        true （默认，与之前版本行为一致）：BFS 扩展时强制
     *                        "下一跳边的时间戳必须严格大于到达当前节点的时间"，
     *                        即 3.5 节定义的严格时态BFS。
     *                        false（Relaxed）：BFS 扩展不看时间，只要 (u,v) 在
     *                        本窗口内有边、v 未访问就可以扩展——退化为普通的
     *                        （有向）图 BFS，遍历结构与 static_bfds 一致。
     *
     *                        背景：时间单调约束会让单次 BFS 能扩展的边大幅
     *                        减少，容易把遍历树切碎成很多小连通块，这本身就
     *                        会破坏物理布局想要的"大块连续簇"，与打分函数
     *                        是否时间衰减无关——这是两个独立的设计维度，之前
     *                        版本一直把它们耦合在一起，这个开关把它们拆开。
     *                        "时态感知"这件事此时完全体现在打分函数
     *                        （src出边 + 时间衰减）上，而不是体现在遍历规则上。
     * @return ordering       ordering[old_node_id] = new_position
     */
    static std::vector<int> compute_ordering(
        const std::vector<Edge>& window_edges,
        int num_vertices,
        long long window_t_start,
        double lambda = 3.0,
        bool use_local_sort = false,
        bool enforce_temporal_constraint = true
    );

    // ==================================================================
    // 跨窗口持久化版本（新增）
    //
    // 上面的 compute_ordering 是纯函数：每次调用都从零重新计算 causal_score，
    // 窗口之间互不影响。这里加一个有状态的实例接口：分数在多次窗口之间累积，
    // 每次新窗口到来时先对历史分数做一次衰减，再叠加本窗口自己的贡献——
    // 让"这个节点最近是不是一直很活跃"这个跨窗口的全局趋势也能影响排序，
    // 而不是每个窗口都当作独立事件从头算。
    //
    // 用法：调用方（比如 StorageEngine 里持有 reorder 策略的地方）创建一个
    // 长期存活的 CausalBFDS_V2 实例，每次 seal 一个新窗口时调用一次
    // compute_ordering_persistent。图规模增长时调用 ensure_capacity。
    //
    // gamma=0 时完全退化为上面的无状态版本（每个窗口分数清零重算），
    // 可以用来验证状态管理本身没有引入bug，再去调 gamma。
    // ==================================================================

    explicit CausalBFDS_V2(double lambda = 0,
                            double gamma = 0.5,
                            bool use_local_sort = true,
                            bool enforce_temporal_constraint = false);

    /**
     * @param window_edges    该时间窗口内的所有边，需已按 timestamp 升序排列
     * @param num_vertices    图的总节点数（可以比上次调用时更大，会自动扩容）
     * @param window_t_start  该窗口的起始时间戳
     * @return ordering       ordering[old_node_id] = new_position
     *
     * 内部更新规则（对每个节点 u）：
     *   persistent_score[u] = gamma * persistent_score[u]   （先衰减上一窗口遗留分数）
     *   persistent_score[u] += Σ exp(-lambda*τ)              （再叠加本窗口贡献，τ定义同上）
     * BFS 用衰减+叠加后的 persistent_score 做 root 选择和层内排序，
     * 其余逻辑（时间约束开关、tail处理等）与 compute_ordering 完全一致。
     */
    std::vector<int> compute_ordering_persistent(
        const std::vector<Edge>& window_edges,
        int num_vertices,
        long long window_t_start
    );

    /// 图规模增长时调用，把内部状态扩容到至少 num_vertices，新节点分数补0。
    /// 也可以不手动调用——compute_ordering_persistent 内部会自动检查并扩容。
    void ensure_capacity(int num_vertices);

    /// 重置跨窗口状态（比如换数据集、重新起一轮实验时用）
    void reset();

private:
    double lambda_;
    double gamma_;
    bool use_local_sort_;
    bool enforce_temporal_constraint_;
    std::vector<double> global_cumulative_score_;
};