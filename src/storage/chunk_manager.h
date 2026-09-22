#pragma once

#include <list>
#include <atomic>
#include <mutex>
#include <vector>
#include <string>
#include <memory>
#include <cstdint>
#include <fstream>
#include <utility>
#include <climits>
#include <unordered_map>
#include <unordered_set>

#include "graph/temporal_graph.h"
#include "cache/cache_policy.h"

// ============================================================
// 磁盘物理格式
// ============================================================
//
// 每个 Chunk 在 data.bin 中的布局（写入顺序）：
//
//   [ChunkHeader]      固定 48 bytes
//   [Body]             edge_count 条 DiskEdge，每条 20 bytes
//   [NodeDirectory]    node_count 条 NodeDirEntry，每条 8 bytes
//
// 读取时：
//   先读 ChunkHeader（48 bytes），拿到 edge_count / node_count / dir_offset
//   用 dir_offset 跳到 NodeDirectory，按 src_id 二分查找节点位置
//   再按 body_offset 定位到该节点边的起始位置，顺序读取 edge_count 条边
//
// 为什么 Directory 放在尾部？
//   写 Body 时才知道各节点的偏移，先写 Body 再追加 Directory，
//   避免在内存中提前构造完整的 Directory 再倒回去写。
//
// ============================================================

// 注意：ts_and_flag 的最高位用于存储 is_deleted 标记。
// 这要求时间戳的有效值必须为非负数且最高位为 0。
// Unix 秒级时间戳在此约束下可表示至公元 2.9 亿年，
// 毫秒级时间戳可表示至公元 29.2 万年，均满足实际需求。
struct DiskEdge {
    int32_t src;
    int32_t dst;
    int64_t ts_and_flag;

    inline bool is_deleted() const {
        return (static_cast<uint64_t>(ts_and_flag) >> 63) & 1u;
    }
    inline int64_t timestamp() const {
        return ts_and_flag & 0x7FFFFFFFFFFFFFFFLL;
    }
    inline void set(int32_t s, int32_t d, int64_t t, bool flag = false) {
        src = s;
        dst = d;
        ts_and_flag = (t & 0x7FFFFFFFFFFFFFFFLL) |
                      (static_cast<int64_t>(flag) << 63);
    }
};
static_assert(sizeof(DiskEdge) == 16, "DiskEdge must be 16 bytes");

// ------ 块内节点目录项（8 bytes） ------
// 记录某个 src 节点在本 Chunk Body 中的起始位置
struct NodeDirEntry {
    int32_t src_id;      // 节点 ID
    int32_t body_offset; // 该节点第一条边在 Body 段中的边索引（不是字节偏移）
                         // 实际字节位置 = ChunkHeader_size + body_offset * sizeof(DiskEdge)
};
static_assert(sizeof(NodeDirEntry) == 8, "NodeDirEntry must be 8 bytes");

// ------ Chunk 头部（56 bytes） ------
struct ChunkHeader {
    uint32_t magic;
    uint8_t  version;
    uint8_t  flags;
    uint16_t record_size;   // 写入时填 16
    uint32_t chunk_id;
    uint32_t window_id;
    uint32_t edge_count;
    uint32_t node_count;
    int64_t  t_min;
    int64_t  t_max;
    uint64_t dir_offset;
    uint32_t checksum;
    uint32_t reserved;      // 4+1+1+2+4+4+4+4+8+8+8+4+4 = 56
};
static_assert(sizeof(ChunkHeader) == 56, "ChunkHeader must be 56 bytes");

static constexpr uint32_t CHUNK_MAGIC = 0x54474B43u;
static constexpr uint8_t  CHUNK_VERSION = 1;

// ============================================================
// ChunkManager
// ============================================================
//
// 职责：
//   1. 把 vector<Edge> 按格式序列化写入 data.bin
//   2. 从 data.bin 按 chunk_id 反序列化读回 vector<Edge>
//   3. 维护 chunk_id -> 文件偏移量 的映射（chunk_offsets_）
//   4. 应用层 LRU 缓存（可选）
//   5. 支持逻辑删除的 write-back（mark_edge_deleted_at / flush_all_dirty）
//
// 不负责：
//   索引维护（由 StorageEngine 负责）
//   重排逻辑（由 StorageEngine 负责）
//
// ------------------------------------------------------------
// 关于 raw / filtered 两条读取通道的设计说明：
//
//   VertexSparseIndex 里记录的 VertexWindowRecord::offset 是节点边在
//   chunk 内【原始 DiskEdge 数组】里的下标（body_offset），这个下标在
//   ingest 阶段就已经写死，且永远不会因为后续的逻辑删除而改变。
//
//   如果 read_chunk() 返回的是"过滤掉已删除边"的 vector<Edge>，那么
//   一旦某个 chunk 里有边被标记删除，同一 chunk 内所有排在它后面的
//   节点的 offset 就会跟这个过滤后的 vector 错位——第一次删除就会
//   让该 chunk 内后续所有基于 offset 的查询算错位置。
//
//   为了避免这个问题：
//     - LRU 缓存里只存"原始、未过滤"的 vector<DiskEdge>（raw）。
//     - read_chunk_raw() 直接返回这份 raw 数据，下标即 body_offset，
//       永远和 VertexWindowRecord::offset 对齐，供 mark_edge_deleted /
//       Q1/Q2 等需要按 offset 定位的调用方使用。
//     - read_chunk() 仍然对外保持"过滤后"的语义，但内部实现改为：
//       先走同一条 fetch_raw_chunk_() 通道拿 raw 数据（复用同一个缓存
//       条目），再在返回前动态过滤掉 is_deleted() 的边。
//
//   这样两条通道共享同一份缓存存储，不会出现"raw 缓存和 filtered
//   缓存不一致"的问题。
//
// ------------------------------------------------------------
// 关于淘汰策略（CachePolicy）的说明：
//
//   ChunkManager 自己不判断“该淘汰哪个 chunk”，只在合适的时机
//   （chunk 加载/命中/淘汰、Q3 扫描的 active 统计）调用当前挂载的
//   CachePolicy 的对应 hook。构造时会自带一个 LRUPolicy 作为
//   默认策略，行为与改造前完全一致；调用 set_cache_policy() 可以
//   换成 FIFO / TAC / ChunkGraph H(v) 等其他实现，用于消融实验对比。
// ============================================================

class ChunkManager {
public:
    static constexpr int DEFAULT_EDGES_PER_CHUNK = 4096;

    explicit ChunkManager(
        const std::string& storage_dir,
        int edges_per_chunk = DEFAULT_EDGES_PER_CHUNK,
        bool truncate = false,
        int cache_size = 32);

    // 写入一组已经分好的 chunk（每个 chunk 是按节点聚合后的边列表）
    // window_id / t_min / t_max 由 StorageEngine 的 seal_buffer_() 传入
    // 返回 {start_chunk_id, chunk_count}
    std::pair<int, int> write_chunks(
        const std::vector<std::vector<Edge>>& chunks,
        uint32_t window_id,
        int64_t t_min,
        int64_t t_max);

    // 读取指定 chunk，返回 Edge 列表（带 LRU 缓存）
    std::vector<Edge> read_chunk(int chunk_id);

    // 读取指定 chunk 的原始 DiskEdge 数组（不过滤已删除边）
    // 下标即 body_offset，与 VertexWindowRecord::offset 语义对齐。
    // 供 mark_edge_deleted 以及需要按 offset 精确定位的调用方使用。
    const std::vector<DiskEdge>& read_chunk_raw(int chunk_id);

    // Q3 专用：只读 ChunkHeader，不读 Body（快速判断时间范围）
    ChunkHeader read_header(int chunk_id);

    // Q3 专用：顺序读取多个连续 chunk 的边，按 [t_start, t_end) 过滤后返回。
    //
    // active_nodes 非空时，会顺带统计每个 chunk 内有多少条（已按时间过滤的）
    // 边的 src 落在 active_nodes 里，并通过当前挂载的 CachePolicy 的
    // on_active_stats() 上报——这一步在 chunk 数据刚读出来、还热在内存里时
    // 顺手完成，不产生额外的磁盘访问，也不需要调用方（QueryEngine）再单独
    // 扫一遍做时间过滤。
    //
    // 不传 t_start/t_end/active_nodes 时保持旧行为：读取整个 chunk 全部边，
    // 不做时间过滤，也不做 active 统计（等价于以前的签名，向后兼容）。
    std::vector<Edge> read_chunks_sequential(
        int start_chunk, int count,
        long long t_start = LLONG_MIN,
        long long t_end   = LLONG_MAX,
        const std::unordered_set<int>* active_nodes = nullptr);

    // Q1/Q2 专用：在已加载的 chunk 内按 src 定位，返回该节点的边
    // 需要先调用 read_chunk 拿到边列表，或者直接用此接口（内部读 chunk + 二分 Directory）
    std::vector<Edge> read_edges_for_vertex(int chunk_id, int src_id);

    bool mark_edge_deleted_at(int chunk_id, int body_offset);
    void flush_all_dirty();
    
    int total_chunks() const;

    // 重启时重建 chunk_offsets_（扫描 Header + NodeDirectory，不读 Body）
    void rebuild_offsets();

    // ------------------------------------------------------------
    // Q3 代价模型（Cr_ours / Cs_ours）专用的轻量辅助方法。
    //
    // 两者都只读 chunk_offsets_（已有成员）和 total_file_bytes_（写入/
    // rebuild_offsets 时顺手维护的文件末尾字节位置缓存），纯内存计算，
    // 不产生任何额外磁盘 I/O，也不触碰缓存。
    //
    // chunk_byte_size(chunk_id)：该 chunk 的字节大小
    //   = 下一个 chunk 的起始偏移 - 本 chunk 起始偏移；
    //   若是最后一个 chunk，则用 total_file_bytes_（文件末尾位置）代替
    //   "下一个 chunk 的偏移"。chunk_id 越界返回 0。
    //
    // total_bytes_in_range(start_chunk, count)：
    //   [start_chunk, start_chunk + count) 这段连续 chunk 范围的总字节数。
    //   由于 data.bin 里所有 chunk 严格按 chunk_id 递增顺序背靠背写入、
    //   中间不留空隙，这个范围的总字节数可以直接用首尾两个偏移相减算出，
    //   是 O(1) 操作，不需要逐个 chunk 累加。
    int64_t chunk_byte_size(int chunk_id) const;
    int64_t total_bytes_in_range(int start_chunk, int count) const;

    // 设置本 ChunkManager 使用的淘汰策略（不转移所有权——调用方负责保证
    // 传入的 policy 存活时间长于接下来会触发淘汰的那些调用）。
    // 传 nullptr 会恢复成内部默认的 LRUPolicy（等价于从未调用过本函数）。
    void set_cache_policy(CachePolicy* policy);

    // Q3 专用：通知当前挂载的策略"新的一轮开始"（TAC 靠这个信号推进轮次
    // 计数；LRU/FIFO 用的是基类空实现，调用了也没有任何效果）。由
    // QueryEngine::get_graph_snapshot 在每次调用开始时自动触发，调用方
    // 不需要手动管理。
    void notify_round_begin();

    //用于 Benchmark 实验统计的对外接口
    size_t total_bytes_read() const { return total_bytes_read_; }
    int    total_chunk_reads() const { return total_chunk_reads_; }
    int    cache_hits() const { return cache_hits_; }
    void   reset_stats() { total_bytes_read_ = 0; total_chunk_reads_ = 0; cache_hits_ = 0; }


    int cache_size_used() const { return static_cast<int>(cache_.size()); }// 调试用

    ~ChunkManager(); // 用于关闭 direct_fd_

private:
    // 把单个 chunk 写到文件末尾，返回该 chunk 在文件中的起始偏移
    int write_single_chunk_(
        const std::vector<Edge>& edges,
        uint32_t chunk_id,
        uint32_t window_id,
        int64_t t_min,
        int64_t t_max);

    void open_file_(bool truncate);

    // [260827 新增] direct_fd_ 的惰性初始化：ingest 阶段只写不读，不需要
    // direct_fd_，没必要在 open_file_ 里就承担"这个环境/这个刚创建的
    // 空文件支不支持 O_DIRECT"的风险；真正第一次要读 chunk 时才尝试，
    // 那时文件必然已经有实际内容。用 std::call_once 保证只做一次、
    // 线程安全（虽然当前架构下同一时刻只有一个线程会真正发起读取，
    // 加这层保护成本几乎为零）。
    //
    // 如果 O_DIRECT 在这个文件系统上不可用（WSL2 挂载在 Windows 盘、
    // vboxsf/vmware 共享目录等场景常见），会打印明确的 WARN 并降级为
    // 普通缓冲 pread 读取——不静默 fallback，因为这直接决定了后续物理
    // I/O 测量数据（--disk-device）有没有意义。use_direct_io_ 记录了
    // 最终实际生效的模式，fetch_raw_chunk_ 据此选择对齐读取还是普通读取。
    void ensure_direct_fd_ready_();

    // 把 Edge 转换为 DiskEdge（填 flags=0）
    static DiskEdge to_disk_edge(const Edge& e);

    // 把 DiskEdge 还原为 Edge
    static Edge from_disk_edge(const DiskEdge& d);

    std::vector<DiskEdge> fallback_raw_;

    // read_chunk() 和 read_chunk_raw() 共享的核心实现：
    // 命中缓存则直接返回缓存里的 raw_edges 并通知策略 on_chunk_hit；
    // 未命中则从磁盘读取 raw body，插入缓存，通知策略 on_chunk_loaded，
    // 若超出容量再向策略要一个 victim 淘汰。
    const std::vector<DiskEdge>& fetch_raw_chunk_(int chunk_id);

    // 淘汰一个缓存条目：若 dirty 则先调用 flush_dirty_entry_ 写回，
    // 再从 cache_ 中移除，并通知当前策略 on_chunk_evicted()。
    void evict_entry_(int chunk_id);

    // 把一个 dirty cache entry 中记录在 dirty_offsets 里的那些 DiskEdge
    // 写回磁盘对应位置（只写被改动过的边，不重写整个 chunk），写完后清空 dirty 标记和 dirty_offsets。
    struct CacheEntry;
    void flush_dirty_entry_(int chunk_id, CacheEntry& entry);

    std::string  storage_dir_;
    std::fstream data_file_;
    int          next_chunk_id_  = 0;
    int          edges_per_chunk_ = DEFAULT_EDGES_PER_CHUNK;

    // chunk_id -> 文件起始偏移（字节）
    // 用于 seek 到正确位置读取
    std::vector<int64_t> chunk_offsets_;

    // data.bin 当前的文件末尾字节位置。写入新 chunk（write_single_chunk_）
    // 和重启重建偏移表（rebuild_offsets）时各自维护一次，供
    // chunk_byte_size() 计算"最后一个 chunk"的大小时使用——避免每次
    // 都去 seek 文件末尾查询，保持这两个辅助方法是纯内存 O(1) 操作。
    int64_t total_file_bytes_ = 0;

    // 缓存：chunk_id -> CacheEntry。缓存的“淘汰顺序”不再由 ChunkManager
    // 自己维护（以前是 lru_list_ + CacheEntry::it），改为委托给
    // cache_policy_，CacheEntry 现在只存数据本体和脏标记。
    int cache_size_ = 32;
    struct CacheEntry {
        std::vector<DiskEdge> raw_edges;     // 原始数据，下标即 body_offset
        bool dirty = false;                  // 是否有未落盘的修改
        std::vector<int> dirty_offsets;      // 被修改过、尚未写回的 body_offset 列表
    };
    std::unordered_map<int, CacheEntry> cache_;

    // 淘汰策略：cache_policy_ 是当前实际使用的策略（裸指针，不拥有）；
    // default_policy_ 是 ChunkManager 自带的缺省 LRU 实现，构造时
    // cache_policy_ 指向它。set_cache_policy(nullptr) 会让
    // cache_policy_ 重新指回 default_policy_.get()。
    std::unique_ptr<CachePolicy> default_policy_;
    CachePolicy* cache_policy_ = nullptr;

    size_t total_bytes_read_ = 0;   // 累计从 data.bin 读取的字节数
    int    total_chunk_reads_ = 0;  // 累计 chunk 读取次数（含缓存命中不算）
    int    cache_hits_ = 0;         // 缓存命中次数

    int direct_fd_ = -1; // 用于 O_DIRECT（或降级后的普通 O_RDONLY）读取的文件描述符
    std::once_flag direct_fd_init_flag_; // 保证 direct_fd_ 只惰性初始化一次
    bool use_direct_io_ = false;         // ensure_direct_fd_ready_ 跑完后，记录最终实际是不是真的走上了 O_DIRECT
};