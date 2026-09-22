#pragma once

#include <list>
#include <mutex>
#include <unordered_map>

#include "cache/cache_policy.h"

// ============================================================
// FIFOPolicy：先进先出（First-In-First-Out）
// ============================================================
//
// 和 LRUPolicy 的关键区别：FIFO 只关心 chunk 第一次被加载进缓存的顺序，
// 不关心之后是否被再次命中——命中不会改变它在队列中的位置。
// select_victim() 永远淘汰"最早被加载进缓存、且至今还没被替换出去"的那个，
// 不管它在这期间被访问过多少次。
//
// 作为消融实验里最基础的 baseline 之一，实现成本接近零：
// on_chunk_hit 留空，on_chunk_loaded/on_chunk_evicted 只做队列的
// 插入/删除，select_victim 直接看队首。
// ============================================================

class FIFOPolicy : public CachePolicy {
public:
    void on_chunk_loaded(int chunk_id) override;
    void on_chunk_evicted(int chunk_id) override;
    int  select_victim() override;

    // on_chunk_hit 不覆写，使用基类的空实现——
    // 这正是 FIFO 和 LRU 的本质区别：命中不影响淘汰顺序。

private:
    std::list<int> queue_;  // front = 最早加载，back = 最晚加载
    std::unordered_map<int, std::list<int>::iterator> pos_;  // chunk_id -> queue_ 中的位置
    std::mutex mtx_;
};
