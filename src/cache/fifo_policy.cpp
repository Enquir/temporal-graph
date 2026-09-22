#include "cache/fifo_policy.h"

void FIFOPolicy::on_chunk_loaded(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    queue_.push_back(chunk_id);
    pos_[chunk_id] = std::prev(queue_.end());
}

void FIFOPolicy::on_chunk_evicted(int chunk_id) {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = pos_.find(chunk_id);
    if (it == pos_.end()) return;
    queue_.erase(it->second);
    pos_.erase(it);
}

int FIFOPolicy::select_victim() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (queue_.empty()) return -1;
    return queue_.front();
}
