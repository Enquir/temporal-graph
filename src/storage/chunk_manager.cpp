#include "storage/chunk_manager.h"
#include "cache/lru_policy.h"

#include <fcntl.h>
#include <unistd.h>
#include <cerrno>
#include <cstdlib>
#include <chrono>
#include <cstring>
#include <climits>
#include <iostream>
#include <algorithm>
#include <stdexcept>
#include <filesystem>

#include <cassert>

// ============================================================
// 内部工具函数
// ============================================================

DiskEdge ChunkManager::to_disk_edge(const Edge& e) {
    DiskEdge d{};
    d.set(e.src, e.dst, e.timestamp, false);  // false = 未删除
    return d;
}

Edge ChunkManager::from_disk_edge(const DiskEdge& d) {
    Edge e{};
    e.src       = d.src;
    e.dst       = d.dst;
    e.timestamp = d.timestamp();  // 用方法读，自动去掉最高位的 flag
    return e;
}

// ============================================================
// 构造 & 文件管理
// ============================================================

ChunkManager::ChunkManager(
    const std::string& storage_dir,
    int edges_per_chunk,
    bool truncate,
    int cache_size)
    : storage_dir_(storage_dir),
      edges_per_chunk_(edges_per_chunk),
      cache_size_(cache_size)
{
    // 默认挂载 LRU 策略，行为与改造前完全一致；
    // 外部可以随后调用 set_cache_policy() 换成别的实现。
    default_policy_ = std::make_unique<LRUPolicy>();
    cache_policy_ = default_policy_.get();

    open_file_(truncate);
    if (!truncate) {
        rebuild_offsets();
    }
}

void ChunkManager::open_file_(bool truncate) {
    std::filesystem::create_directories(storage_dir_);
    auto file_path = std::filesystem::path(storage_dir_) / "data.bin";
    std::string file_path_str = file_path.string();

    // [260827 修复] 不再依赖 fstream 的 in|out|trunc 组合去"顺便创建"
    // 文件——这个组合在文件完全不存在时，不同 libstdc++ 版本/平台的
    // 创建行为并不总是可靠（这正是之前 "Failed to open data.bin in: ..."
    // 报错的根源：第一次 open 因为文件不存在而失败后，原来的重试分支
    // 用的是完全相同的 flag，等于又失败了一次）。
    //
    // 这里先用一次性的 POSIX open(O_CREAT, ...) 显式保证文件存在（如果
    // truncate=true 还会顺带清空），立即 close 掉；接下来 fstream 打开的
    // 一定是一个已经真实存在的文件（可能是刚创建的空文件，也可能是已有
    // 数据的文件），行为在所有平台/环境下都是确定的，不再需要任何重试。
    {
        int flags = O_RDWR | O_CREAT;
        if (truncate) {
            flags |= O_TRUNC;
        }
        int fd = ::open(file_path_str.c_str(), flags, 0644);
        if (fd < 0) {
            throw std::runtime_error("Failed to create/open data.bin in " + storage_dir_ +
                                      ": " + std::string(std::strerror(errno)));
        }
        ::close(fd);
    }

    if (data_file_.is_open()) {
        data_file_.close();
    }
    data_file_.clear();
    // 文件此刻已确定存在，正常打开即可，不再需要 trunc（上面已经做过了）。
    data_file_.open(file_path, std::ios::binary | std::ios::in | std::ios::out);
    if (!data_file_) {
        throw std::runtime_error("Failed to open data.bin fstream in: " + storage_dir_ +
                                  " (errno: " + std::string(std::strerror(errno)) + ")");
    }

    // direct_fd_ 不在这里打开——见 ensure_direct_fd_ready_() 的说明。
    // 这里只负责关掉可能存在的旧 fd（正常情况下 open_file_ 只在构造函数
    // 里调用一次，不会有旧 fd，这行纯粹是防御性的）。
    if (direct_fd_ >= 0) {
        ::close(direct_fd_);
        direct_fd_ = -1;
    }
}

void ChunkManager::ensure_direct_fd_ready_() {
    std::call_once(direct_fd_init_flag_, [this]() {
        auto file_path = std::filesystem::path(storage_dir_) / "data.bin";
        std::string file_path_str = file_path.string();

        int fd = ::open(file_path_str.c_str(), O_RDONLY | O_DIRECT);
        if (fd >= 0) {
            direct_fd_ = fd;
            use_direct_io_ = true;
            return;
        }

        // O_DIRECT 在这个环境/文件系统上不可用（WSL2 挂载在 Windows 盘、
        // vboxsf/vmware 共享目录、部分网络文件系统等场景常见，open() 会
        // 返回 EINVAL）。这里不能静默降级——O_DIRECT 是否真的生效，直接
        // 决定了物理 I/O 测量（--disk-device）测出来的数字有没有意义，
        // 必须显式告知调用方，而不是让人以为在用 O_DIRECT、实际上悄悄
        // 退回了普通缓冲 I/O。
        std::cerr << "[WARN] O_DIRECT 在 " << file_path_str
                  << " 上打开失败（errno: " << std::strerror(errno) << "），"
                  << "已降级为普通缓冲 I/O 读取。这意味着 OS page cache 会重新"
                  << "介入，--disk-device 测出来的物理读盘量不再能反映真正"
                  << "绕过缓存后的效果。\n";

        fd = ::open(file_path_str.c_str(), O_RDONLY);
        if (fd < 0) {
            throw std::runtime_error("ensure_direct_fd_ready_: 打开 data.bin 失败（普通模式也失败）: " +
                                      std::string(std::strerror(errno)));
        }
        direct_fd_ = fd;
        use_direct_io_ = false;
    });
}

void ChunkManager::set_cache_policy(CachePolicy* policy) {
    cache_policy_ = (policy != nullptr) ? policy : default_policy_.get();
}

void ChunkManager::notify_round_begin() {
    if (cache_policy_ != nullptr) {
        cache_policy_->on_round_begin();
    }
}

ChunkManager::~ChunkManager() {
    if (direct_fd_ >= 0) {
        close(direct_fd_);
    }
}

// ============================================================
// 重建文件偏移（重启时调用，只读 Header + NodeDirectory，不读 Body）
// ============================================================

void ChunkManager::rebuild_offsets() {
    chunk_offsets_.clear();
    next_chunk_id_ = 0;

    data_file_.seekg(0, std::ios::beg);
    data_file_.clear();

    while (true) {
        // 记录当前 Chunk 的起始位置
        int64_t chunk_start = static_cast<int64_t>(data_file_.tellg());

        // 读 ChunkHeader
        ChunkHeader hdr{};
        data_file_.read(reinterpret_cast<char*>(&hdr), sizeof(ChunkHeader));
        if (!data_file_ || data_file_.gcount() < static_cast<std::streamsize>(sizeof(ChunkHeader))) {
            break;  // 文件结束或不足一个 Header，停止
        }

        // 校验 magic
        if (hdr.magic != CHUNK_MAGIC) {
            throw std::runtime_error(
                "data.bin corrupted: bad magic at offset " + std::to_string(chunk_start));
        }
        if (hdr.chunk_id != static_cast<uint32_t>(next_chunk_id_)) {
            throw std::runtime_error(
                "data.bin corrupted: expected chunk_id " + std::to_string(next_chunk_id_) +
                " but got " + std::to_string(hdr.chunk_id));
        }

        chunk_offsets_.push_back(chunk_start);
        ++next_chunk_id_;

        // 跳过 Body + NodeDirectory，定位到下一个 Chunk 起始
        // dir_offset 是相对于本 Chunk 起始的字节偏移
        // NodeDirectory 大小 = node_count * sizeof(NodeDirEntry)
        int64_t next_chunk_start =
            chunk_start +
            static_cast<int64_t>(hdr.dir_offset) +
            static_cast<int64_t>(hdr.node_count) * static_cast<int64_t>(sizeof(NodeDirEntry));

        data_file_.seekg(next_chunk_start, std::ios::beg);
        if (!data_file_) {
            break;
        }
    }

    data_file_.clear();
    data_file_.seekp(0, std::ios::end);
    // 重启场景下 total_file_bytes_ 没有经历过 write_single_chunk_ 的逐次
    // 累积，这里用当前 seekp(end) 之后的位置一次性补上，语义与写入路径
    // 保持一致（都是"文件末尾字节位置"）。
    total_file_bytes_ = static_cast<int64_t>(data_file_.tellp());
}

// ============================================================
// 写入
// ============================================================

int ChunkManager::write_single_chunk_(
    const std::vector<Edge>& edges,
    uint32_t chunk_id,
    uint32_t window_id,
    int64_t  t_min,
    int64_t  t_max)
{
    if (edges.empty()) return static_cast<int>(chunk_id);

    // --- 定位到文件末尾，记录本 Chunk 起始偏移 ---
    data_file_.seekp(0, std::ios::end);
    int64_t chunk_start = static_cast<int64_t>(data_file_.tellp());
    chunk_offsets_.push_back(chunk_start);

    // --- 构造 NodeDirectory（写 Body 的过程中顺手建） ---
    // 每个 src 第一次出现时记录 body_offset
    std::vector<NodeDirEntry> dir;
    int64_t real_t_min = LLONG_MAX;
    int64_t real_t_max = LLONG_MIN;
    {
        int prev_src = -1;
        int body_idx = 0;
        for (const auto& e : edges) {
            if (e.timestamp < real_t_min) real_t_min = e.timestamp;
            if (e.timestamp > real_t_max) real_t_max = e.timestamp;

            if (e.src != prev_src) {
                NodeDirEntry entry{};
                entry.src_id      = static_cast<int32_t>(e.src);
                entry.body_offset = static_cast<int32_t>(body_idx);
                dir.push_back(entry);
                prev_src = e.src;
            }
            ++body_idx;
        }
    }

    // --- 计算 dir_offset（相对于本 Chunk 起始的字节偏移） ---
    uint64_t dir_offset =
        static_cast<uint64_t>(sizeof(ChunkHeader)) +
        static_cast<uint64_t>(edges.size()) * sizeof(DiskEdge);

    // --- 写 ChunkHeader ---
    ChunkHeader hdr{};
    hdr.magic       = CHUNK_MAGIC;
    hdr.version     = CHUNK_VERSION;
    hdr.flags       = 0x01;  // bit0=已重排（StorageEngine 总是先重排再写）
    hdr.record_size = static_cast<uint16_t>(sizeof(DiskEdge));
    hdr.chunk_id    = chunk_id;
    hdr.window_id   = window_id;
    hdr.edge_count  = static_cast<uint32_t>(edges.size());
    hdr.node_count  = static_cast<uint32_t>(dir.size());
    hdr.t_min       = real_t_min;
    hdr.t_max       = real_t_max;
    hdr.dir_offset  = dir_offset;
    hdr.checksum    = 0;  // 暂时不计算，预留字段
    hdr.reserved    = 0;

    data_file_.write(reinterpret_cast<const char*>(&hdr), sizeof(ChunkHeader));

    // --- 写 Body（DiskEdge 数组） ---
    for (const auto& e : edges) {
        DiskEdge d = to_disk_edge(e);
        data_file_.write(reinterpret_cast<const char*>(&d), sizeof(DiskEdge));
    }

    // --- 写 NodeDirectory ---
    for (const auto& entry : dir) {
        data_file_.write(reinterpret_cast<const char*>(&entry), sizeof(NodeDirEntry));
    }

    // 此刻写位置正好在本 chunk 末尾（NodeDirectory 写完之后），
    // 顺手记录成当前的文件末尾字节位置，chunk_byte_size() 计算
    // "最后一个 chunk" 的大小时会用到，不需要每次都去 seek 查询。
    total_file_bytes_ = static_cast<int64_t>(data_file_.tellp());

    return static_cast<int>(chunk_id);
}

std::pair<int, int> ChunkManager::write_chunks(
    const std::vector<std::vector<Edge>>& chunks,
    uint32_t window_id,
    int64_t  t_min,
    int64_t  t_max)
{
    int start_chunk = next_chunk_id_;
    int count = 0;

    for (const auto& chunk : chunks) {
        if (chunk.empty()) continue;
        write_single_chunk_(chunk, static_cast<uint32_t>(next_chunk_id_), window_id, t_min, t_max);
        ++next_chunk_id_;++count;
    }

    data_file_.flush();
    return {start_chunk, count};
}

// ============================================================
// 读取
// ============================================================

ChunkHeader ChunkManager::read_header(int chunk_id) {
    if (chunk_id < 0 || chunk_id >= total_chunks()) {
        throw std::runtime_error("read_header: invalid chunk_id " + std::to_string(chunk_id));
    }

    ChunkHeader hdr{};
    data_file_.clear();
    data_file_.seekg(chunk_offsets_[chunk_id], std::ios::beg);
    data_file_.read(reinterpret_cast<char*>(&hdr), sizeof(ChunkHeader));

    if (!data_file_) {
        throw std::runtime_error("read_header: I/O error on chunk " + std::to_string(chunk_id));
    }
    if (hdr.magic != CHUNK_MAGIC) {
        throw std::runtime_error("read_header: bad magic on chunk " + std::to_string(chunk_id));
    }
    return hdr;
}

/*const std::vector<DiskEdge>& ChunkManager::fetch_raw_chunk_(int chunk_id) {
    auto load_start = std::chrono::high_resolution_clock::now();
    
    // --- 缓存命中：直接返回缓存里的 raw 数据，通知策略 on_chunk_hit ---
    if (cache_size_ > 0) {
        auto it = cache_.find(chunk_id);
        if (it != cache_.end()) {
            ++cache_hits_;
            if (cache_policy_ != nullptr) {
                cache_policy_->on_chunk_hit(chunk_id);
            }
            return it->second.raw_edges;
        }
    }

    // --- 未命中：从磁盘读取 Header + raw Body ---
    data_file_.clear();
    data_file_.seekg(chunk_offsets_[chunk_id], std::ios::beg);
    ChunkHeader hdr{};
    data_file_.read(reinterpret_cast<char*>(&hdr), sizeof(ChunkHeader));

    if (!data_file_ || hdr.magic != CHUNK_MAGIC) {
        throw std::runtime_error("read_chunk: corrupted chunk " + std::to_string(chunk_id));
    }

    std::vector<DiskEdge> raw(hdr.edge_count);
    if (hdr.edge_count > 0) {
        data_file_.read(reinterpret_cast<char*>(raw.data()),
                         static_cast<std::streamsize>(hdr.edge_count) * sizeof(DiskEdge));
        if (!data_file_) {
            throw std::runtime_error("read_chunk: I/O error reading body of chunk " +
                                     std::to_string(chunk_id));
        }
    }

    ++total_chunk_reads_;
    total_bytes_read_ += sizeof(ChunkHeader) +
                          static_cast<size_t>(hdr.edge_count) * sizeof(DiskEdge);

    // --- 插入缓存，通知策略 on_chunk_loaded，超容量则问策略要 victim ---
    if (cache_size_ > 0) {
        CacheEntry entry;
        entry.raw_edges = std::move(raw);
        entry.dirty = false;
        cache_[chunk_id] = std::move(entry);

        if (cache_policy_ != nullptr) {
            cache_policy_->on_chunk_loaded(chunk_id);
        }

        if (static_cast<int>(cache_.size()) > cache_size_) {
            int victim = (cache_policy_ != nullptr) ? cache_policy_->select_victim() : -1;
            if (victim != -1) {
                evict_entry_(victim);
            }
        }
        return cache_[chunk_id].raw_edges;
    }
    assert(static_cast<int>(cache_.size()) <= cache_size_ + 1);

    fallback_raw_ = std::move(raw);
    return fallback_raw_;
}*/

const std::vector<DiskEdge>& ChunkManager::fetch_raw_chunk_(int chunk_id) {
    // --- 缓存命中 ---
    if (cache_size_ > 0) {
        auto it = cache_.find(chunk_id);
        if (it != cache_.end()) {
            ++cache_hits_;
            if (cache_policy_ != nullptr) {
                cache_policy_->on_chunk_hit(chunk_id);
            }
            return it->second.raw_edges;
        }
    }

    // ===============================================================
    // --- 未命中：优先用 O_DIRECT 绕过 OS Page Cache 硬读；
    //     该环境不支持 O_DIRECT 时 ensure_direct_fd_ready_() 会打印
    //     WARN 并降级为普通缓冲 pread，use_direct_io_ 记录实际生效模式 ---
    // ===============================================================
    ensure_direct_fd_ready_();

    int64_t start_offset = chunk_offsets_[chunk_id];
    // 取出整个 chunk 的大小 (Header + Body + Directory)
    int64_t chunk_size = chunk_byte_size(chunk_id);

    char* tmp_buf = nullptr;
    ssize_t bytes_read = 0;
    int64_t shift = 0;          // 普通降级路径下恒为 0（不需要对齐 padding）
    size_t buf_size = 0;

    if (use_direct_io_) {
        size_t ALIGN = 4096; // 4KB 对齐，O_DIRECT 强制要求
        // 计算向下的 4KB 对齐边界，和偏差量 shift
        int64_t aligned_offset = (start_offset / ALIGN) * ALIGN;
        shift = start_offset - aligned_offset;
        // 计算需要读的 4KB 对齐总长度
        buf_size = ((shift + chunk_size + ALIGN - 1) / ALIGN) * ALIGN;

        // 分配 4KB 对齐的内存（这是 O_DIRECT 强制要求的）
        if (posix_memalign((void**)&tmp_buf, ALIGN, buf_size) != 0) {
            throw std::runtime_error("fetch_raw_chunk: posix_memalign failed");
        }

        // pread 直接打到 NVMe 固态硬盘上！
        bytes_read = pread(direct_fd_, tmp_buf, buf_size, aligned_offset);
        if (bytes_read < 0) {
            int saved_errno = errno;
            free(tmp_buf);
            throw std::runtime_error("fetch_raw_chunk: O_DIRECT pread failed: " +
                                      std::string(std::strerror(saved_errno)));
        }
    } else {
        // 降级路径：普通缓冲 pread，不需要 4KB 对齐，直接读需要的字节数。
        buf_size = static_cast<size_t>(chunk_size);
        tmp_buf = static_cast<char*>(malloc(buf_size));
        if (tmp_buf == nullptr) {
            throw std::runtime_error("fetch_raw_chunk: malloc failed");
        }
        bytes_read = pread(direct_fd_, tmp_buf, buf_size, start_offset);
        if (bytes_read < 0) {
            int saved_errno = errno;
            free(tmp_buf);
            throw std::runtime_error("fetch_raw_chunk: pread failed: " +
                                      std::string(std::strerror(saved_errno)));
        }
    }

    // 【关键修复】pread 允许"短读"：请求长度是向上取整到 4KB 边界的
    // （O_DIRECT 路径），如果这个 chunk 恰好是文件里最后一个（或足够
    // 靠近文件末尾），对齐后的读取区间很可能超出文件真实末尾——data.bin
    // 是紧凑打包的，文件总大小几乎不可能刚好落在 4096 的整数倍上。这种
    // 情况下内核只会老实读到 EOF 为止，返回值小于请求长度，这是合法的
    // POSIX 行为，不是错误，上面 `bytes_read < 0` 那个检查完全捕捉不到。
    // 不检查的后果：tmp_buf 里超出实际读到范围的部分是未初始化内存，
    // 后面会被当成 ChunkHeader/Body 解析（普通降级路径理论上不会触发，
    // 因为请求长度就是精确的 chunk_size，没有多余 padding，但统一做
    // 这个检查不多花什么成本，也顺便防住其它意外的短读场景）。
    //
    // 真正需要保证的只是"我们要用的那部分数据 [shift, shift+chunk_size)
    // 有没有被完整读到"——O_DIRECT 路径下 4KB 对齐多读的尾部 padding
    // 就算因为撞上 EOF 没读满也无所谓，反正后面不会用到那部分内存。
    if (bytes_read < static_cast<ssize_t>(shift + chunk_size)) {
        free(tmp_buf);
        throw std::runtime_error(
            "fetch_raw_chunk: short read on chunk " + std::to_string(chunk_id) +
            " (direct_io=" + (use_direct_io_ ? "true" : "false") +
            ", requested " + std::to_string(buf_size) + " bytes, got " +
            std::to_string(bytes_read) + ", needed at least " +
            std::to_string(shift + chunk_size) + ")");
    }

    // 1. 拷贝出 ChunkHeader
    ChunkHeader hdr{};
    std::memcpy(&hdr, tmp_buf + shift, sizeof(ChunkHeader));
    if (hdr.magic != CHUNK_MAGIC) {
        free(tmp_buf);
        throw std::runtime_error("fetch_raw_chunk: corrupted chunk!");
    }

    // 2. 拷贝出 Body (DiskEdge 数组)
    std::vector<DiskEdge> raw(hdr.edge_count);
    if (hdr.edge_count > 0) {
        std::memcpy(raw.data(), tmp_buf + shift + sizeof(ChunkHeader), 
                    hdr.edge_count * sizeof(DiskEdge));
    }
    
    // 释放临时内存
    free(tmp_buf);

    ++total_chunk_reads_;
    total_bytes_read_ += sizeof(ChunkHeader) + static_cast<size_t>(hdr.edge_count) * sizeof(DiskEdge);

    // --- 插入缓存 ---
    if (cache_size_ > 0) {
        // 如果缓存已满，先淘汰旧条目，腾出空间
        while (static_cast<int>(cache_.size()) >= cache_size_) {
            int victim = (cache_policy_ != nullptr) ? cache_policy_->select_victim() : -1;
            if (victim != -1 && victim != chunk_id) {
                evict_entry_(victim);
            } else {
                // 如果淘汰不出其他 chunk（或者返回了自己），中断以防死循环
                break;
            }
        }

        CacheEntry entry;
        entry.raw_edges = std::move(raw);
        entry.dirty = false;
        auto [it, inserted] = cache_.insert_or_assign(chunk_id, std::move(entry));

        if (cache_policy_ != nullptr) {
            cache_policy_->on_chunk_loaded(chunk_id);
        }

        return it->second.raw_edges;
    }

    fallback_raw_ = std::move(raw);
    return fallback_raw_;
}

std::vector<Edge> ChunkManager::read_chunk(int chunk_id) {
    if (chunk_id < 0 || chunk_id >= total_chunks()) {
        return {};
    }

    std::vector<DiskEdge> raw = fetch_raw_chunk_(chunk_id);

    // 对外语义不变：过滤掉已逻辑删除的边
    std::vector<Edge> edges;
    edges.reserve(raw.size());
    for (const auto& d : raw) {
        if (!d.is_deleted()) {
            edges.push_back(from_disk_edge(d));
        }
    }
    return edges;
}

const std::vector<DiskEdge>& ChunkManager::read_chunk_raw(int chunk_id) {
    if (chunk_id < 0 || chunk_id >= total_chunks()) {
        static const std::vector<DiskEdge> empty_vec;
        return empty_vec;
    }
    return fetch_raw_chunk_(chunk_id);
}

std::vector<Edge> ChunkManager::read_edges_for_vertex(int chunk_id, int src_id) {
    // 这里走的是过滤后的 read_chunk()，线性扫描按 src 匹配，
    auto edges = read_chunk(chunk_id);
    std::vector<Edge> result;
    for (const auto& e : edges) {
        if (e.src == src_id) {
            result.push_back(e);
        }
    }
    return result;
}

std::vector<Edge> ChunkManager::read_chunks_sequential(
    int start_chunk, int count,
    long long t_start, long long t_end,
    const std::unordered_set<int>* active_nodes)
{
    std::vector<Edge> result;
    if (count <= 0) return result;

    int end_chunk = std::min(start_chunk + count, total_chunks());
    for (int cid = start_chunk; cid < end_chunk; ++cid) {
        auto edges = read_chunk(cid);  // 已过滤逻辑删除边

        // 按 [t_start, t_end) 过滤，并顺带统计 active_nodes 命中的边数。
        // 不传 t_start/t_end 时默认值是 LLONG_MIN/LLONG_MAX，过滤条件恒真，
        // 等价于不过滤——保持旧调用方式（不传这几个参数）的行为不变。
        std::vector<Edge> filtered;
        filtered.reserve(edges.size());
        std::vector<Edge> active_edges;  // src ∈ active_nodes 的子集，喂给策略做第一/三层统计
        for (const auto& e : edges) {
            if (e.timestamp >= t_start && e.timestamp < t_end) {
                filtered.push_back(e);
                if (active_nodes != nullptr && active_nodes->count(e.src) > 0) {
                    active_edges.push_back(e);
                }
            }
        }

        if (cache_policy_ != nullptr) {
            cache_policy_->on_active_stats(cid, active_edges);
        }

        result.insert(result.end(), filtered.begin(), filtered.end());
    }
    return result;
}


int ChunkManager::total_chunks() const {
    return static_cast<int>(chunk_offsets_.size());
}

int64_t ChunkManager::chunk_byte_size(int chunk_id) const {
    const int n = static_cast<int>(chunk_offsets_.size());
    if (chunk_id < 0 || chunk_id >= n) {
        return 0;
    }
    int64_t start = chunk_offsets_[chunk_id];
    int64_t end = (chunk_id + 1 < n) ? chunk_offsets_[chunk_id + 1] : total_file_bytes_;
    return end - start;
}

int64_t ChunkManager::total_bytes_in_range(int start_chunk, int count) const {
    const int n = static_cast<int>(chunk_offsets_.size());
    if (count <= 0 || start_chunk < 0 || start_chunk >= n) {
        return 0;
    }
    int end_chunk = std::min(start_chunk + count, n);  // 半开区间右端
    int64_t start_offset = chunk_offsets_[start_chunk];
    int64_t end_offset = (end_chunk < n) ? chunk_offsets_[end_chunk] : total_file_bytes_;
    return end_offset - start_offset;
}

// ============================================================
// 逻辑删除：write-back
// ============================================================

void ChunkManager::flush_dirty_entry_(int chunk_id, CacheEntry& entry) {
    int64_t chunk_start = chunk_offsets_[chunk_id];

    for (int offset : entry.dirty_offsets) {
        if (offset < 0 || offset >= static_cast<int>(entry.raw_edges.size())) {
            continue;  // 防御性检查，理论上不会发生
        }
        int64_t edge_pos = chunk_start +
                            static_cast<int64_t>(sizeof(ChunkHeader)) +
                            static_cast<int64_t>(offset) * sizeof(DiskEdge);

        data_file_.clear();
        data_file_.seekp(edge_pos, std::ios::beg);
        data_file_.write(reinterpret_cast<const char*>(&entry.raw_edges[offset]), sizeof(DiskEdge));
        if (!data_file_) {
            throw std::runtime_error("flush_dirty_entry_: I/O error writing chunk " +
                                     std::to_string(chunk_id));
        }
    }
    data_file_.flush();

    entry.dirty = false;
    entry.dirty_offsets.clear();
}

void ChunkManager::evict_entry_(int chunk_id) {
    auto it = cache_.find(chunk_id);
    if (it == cache_.end()) return;

    if (it->second.dirty) {
        flush_dirty_entry_(chunk_id, it->second);
    }
    cache_.erase(it);

    if (cache_policy_ != nullptr) {
        cache_policy_->on_chunk_evicted(chunk_id);
    }
}

bool ChunkManager::mark_edge_deleted_at(int chunk_id, int body_offset) {
    if (chunk_id < 0 || chunk_id >= total_chunks()) {
        return false;
    }

    // --- Case 1：chunk 在缓存里，只改内存，标 dirty，不立即写盘 ---
    if (cache_size_ > 0) {
        auto it = cache_.find(chunk_id);
        if (it != cache_.end()) {
            auto& entry = it->second;
            if (body_offset < 0 || body_offset >= static_cast<int>(entry.raw_edges.size())) {
                return false;
            }
            DiskEdge& d = entry.raw_edges[body_offset];
            if (d.is_deleted()) {
                return true;  // 已经是删除状态
            }
            d.set(d.src, d.dst, d.timestamp(), true);
            entry.dirty = true;
            entry.dirty_offsets.push_back(body_offset);
            return true;
        }
    }

    // --- Case 2：chunk 不在缓存里，read-modify-write 直接落盘 ---
    ChunkHeader hdr = read_header(chunk_id);  // 内部已校验 magic
    if (body_offset < 0 || body_offset >= static_cast<int>(hdr.edge_count)) {
        return false;
    }

    int64_t edge_pos = chunk_offsets_[chunk_id] +
                        static_cast<int64_t>(sizeof(ChunkHeader)) +
                        static_cast<int64_t>(body_offset) * sizeof(DiskEdge);

    data_file_.clear();
    data_file_.seekg(edge_pos, std::ios::beg);
    DiskEdge d{};
    data_file_.read(reinterpret_cast<char*>(&d), sizeof(DiskEdge));
    if (!data_file_) {
        throw std::runtime_error("mark_edge_deleted_at: I/O error reading chunk " +
                                 std::to_string(chunk_id));
    }

    if (d.is_deleted()) {
        return true;
    }

    d.set(d.src, d.dst, d.timestamp(), true);

    data_file_.clear();
    data_file_.seekp(edge_pos, std::ios::beg);
    data_file_.write(reinterpret_cast<const char*>(&d), sizeof(DiskEdge));
    if (!data_file_) {
        throw std::runtime_error("mark_edge_deleted_at: I/O error writing chunk " +
                                 std::to_string(chunk_id));
    }
    data_file_.flush();

    return true;
}

void ChunkManager::flush_all_dirty() {
    for (auto& kv : cache_) {
        if (kv.second.dirty) {
            flush_dirty_entry_(kv.first, kv.second);
        }
    }
}