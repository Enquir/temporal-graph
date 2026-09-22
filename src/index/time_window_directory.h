#pragma once

#include <string>
#include <vector>

struct TimeWindowMeta {
    int window_id;
    long long t_start;
    long long t_end;
    int start_chunk;
    int chunk_count;
};

class TimeWindowDirectory {
public:
    void append(const TimeWindowMeta& meta);

    std::vector<TimeWindowMeta> query_windows(long long t_start, long long t_end) const;

    void save(const std::string& path) const;
    void load(const std::string& path);

    std::size_t size() const;

    // 按 window_id 直接返回该窗口元数据（window_id 越界抛异常）
    TimeWindowMeta window_at(int window_id) const;

private:
    std::vector<TimeWindowMeta> windows_;
};
