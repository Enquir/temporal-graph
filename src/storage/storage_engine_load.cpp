// ============================================================
// storage_engine_load.cpp
//
// 从磁盘恢复 StorageEngine 的实现，放在 src/storage/ 下。
//
// 使用方式：
//   // 全新写入
//   StorageEngine engine(config, num_vertices);
//   engine.ingest(edges);
//   engine.flush();
//
//   // 重启后从磁盘恢复
//   auto engine = StorageEngine::load_from_disk(storage_dir, cache_size);
//   auto result = engine->get_edges(u, t_start, t_end);
// ============================================================

#include "storage/storage_engine.h"

#include <filesystem>
#include <stdexcept>

#include "storage/storage_meta.h"

std::unique_ptr<StorageEngine> StorageEngine::load_from_disk(
    const std::string& storage_dir,
    int cache_size)
{
    namespace fs = std::filesystem;

    // --- 路径拼接 ---
    fs::path base(storage_dir);
    fs::path index_dir = base / "index";

    auto meta_path  = (index_dir / "storage_meta.bin").string();
    auto tw_path    = (index_dir / "time_window_directory.bin").string();
    auto vidx_path  = (index_dir / "vertex_sparse_index.bin").string();
    auto data_path  = (base / "data.bin").string();

    // --- 文件存在性检查 ---
    for (const auto& p : {meta_path, tw_path, vidx_path, data_path}) {
        if (!fs::exists(p)) {
            throw std::runtime_error("Missing file for recovery: " + p);
        }
    }

    // --- Step 1: 读 StorageMeta，获取关键配置 ---
    // StorageMeta::load() 内部有 magic + version 校验，损坏时会抛异常。
    StorageMeta meta{};
    meta.load(meta_path);

    // --- Step 2: 构造 StorageEngine（truncate=false，不清空 data.bin）---
    // buffer_capacity 设为 1 表示恢复模式基本不会积累新数据。
    // 如果恢复后还需要继续追加写入，把 buffer_capacity 改成正常值即可。
    StorageConfig config;
    config.storage_dir     = storage_dir;
    config.edges_per_chunk = meta.edges_per_chunk;
    config.cache_size      = cache_size;
    config.buffer_capacity = 1;

    // 调用私有构造函数，truncate=false，ChunkManager 不会清空文件。
    auto engine = std::unique_ptr<StorageEngine>(
        new StorageEngine(config, meta.num_vertices, /*truncate=*/false));

    // --- Step 3: chunk_offsets_ 已由 ChunkManager 构造时自动重建 ---
    // ChunkManager(truncate=false) 会调用 rebuild_offsets()，
    // 扫描 data.bin 的所有 ChunkHeader，恢复 chunk_offsets_ 列表。
    // 这里不需要额外操作。

    // --- Step 4: 加载时间窗口目录 ---
    engine->tw_directory_.load(tw_path);

    // --- Step 5: 加载节点稀疏索引 ---
    engine->vertex_index_.load(vidx_path);

    // --- Step 6: 恢复运行时状态字段 ---
    engine->next_window_id_ = static_cast<int>(engine->tw_directory_.size());
    engine->total_edges_    = meta.num_edges;
    engine->min_ts_         = meta.min_timestamp;
    engine->max_ts_         = meta.max_timestamp;

    return engine;
}