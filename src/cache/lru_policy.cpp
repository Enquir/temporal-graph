#include "cache/lru_policy.h"

void LRUPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    order_.push_front(chunk_id);
    pos_[chunk_id] = order_.begin();
}

void LRUPolicy::on_chunk_hit(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    
    auto it = pos_.find(chunk_id);
    if (it == pos_.end()) return;  

    // 将命中的节点直接移动到链表头部：
    // O(1) 指针调整，不触发任何内存申请 (malloc/new) 与释放 (free/delete)
    order_.splice(order_.begin(), order_, it->second);
    
    // 注意：std::list::splice 不会使迭代器失效，
    // it->second 依然有效且已位于链表头部，无需重复更新 pos_
}

void LRUPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = pos_.find(chunk_id);
    if (it == pos_.end()) return;
    
    order_.erase(it->second);  // 链表中移除
    pos_.erase(it);            // 哈希表中移除
}

int LRUPolicy::select_victim() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (order_.empty()) return -1;
    return order_.back();
}