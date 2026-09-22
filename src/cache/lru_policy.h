#pragma once

#include <list>
#include <mutex>
#include <algorithm>
#include <unordered_map>

#include "cache/cache_policy.h"

// ============================================================
// LRUPolicy：最近最少使用（Least Recently Used）
// ============================================================
//
// 内部维护双向链表 order_ 与哈希表 pos_：
// - 最近访问/加载的 chunk 位于链表头部；
// - 最久未使用的 chunk 位于链表尾部；
// - select_victim() 直接返回链表尾部元素。
// ============================================================

class LRUPolicy : public CachePolicy {
public:
    void on_chunk_loaded(int chunk_id) override;
    void on_chunk_hit(int chunk_id) override;
    void on_chunk_evicted(int chunk_id) override;
    int  select_victim() override;

private:
    std::list<int> order_;  // front = 最近使用，back = 最久未使用
    std::unordered_map<int, std::list<int>::iterator> pos_;  // chunk_id -> order_ 中的位置
    std::mutex mtx_;
};