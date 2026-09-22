#include "index/time_window_directory.h"

#include <cstdint>
#include <fstream>
#include <stdexcept>

namespace {

constexpr uint32_t kTwMagic = 0x54574E44; // "TWND"
constexpr int32_t kTwVersion = 1;

} // namespace

void TimeWindowDirectory::append(const TimeWindowMeta& meta) {
    windows_.push_back(meta);
}

std::vector<TimeWindowMeta> TimeWindowDirectory::query_windows(long long t_start, long long t_end) const {
    std::vector<TimeWindowMeta> result;
    if (t_end <= t_start || windows_.empty()) {
        return result;
    }

    std::size_t left = 0;
    std::size_t right = windows_.size();
    while (left < right) {
        std::size_t mid = (left + right) / 2;
        if (windows_[mid].t_end < t_start) {
            left = mid + 1;
        } else {
            right = mid;
        }
    }

    for (std::size_t i = left; i < windows_.size(); ++i) {
        const auto& meta = windows_[i];
        if (meta.t_start >= t_end) {
            break;
        }
        if (meta.t_end >= t_start) {
            result.push_back(meta);
        }
    }

    return result;
}

void TimeWindowDirectory::save(const std::string& path) const {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("Failed to write: " + path);
    }
    uint32_t magic = kTwMagic;
    int32_t version = kTwVersion;
    out.write(reinterpret_cast<const char*>(&magic), sizeof(uint32_t));
    out.write(reinterpret_cast<const char*>(&version), sizeof(int32_t));

    int32_t count = static_cast<int32_t>(windows_.size());
    out.write(reinterpret_cast<const char*>(&count), sizeof(int32_t));
    for (const auto& meta : windows_) {
        int32_t window_id = meta.window_id;
        int64_t t_start = meta.t_start;
        int64_t t_end = meta.t_end;
        int32_t start_chunk = meta.start_chunk;
        int32_t chunk_count = meta.chunk_count;
        out.write(reinterpret_cast<const char*>(&window_id), sizeof(int32_t));
        out.write(reinterpret_cast<const char*>(&t_start), sizeof(int64_t));
        out.write(reinterpret_cast<const char*>(&t_end), sizeof(int64_t));
        out.write(reinterpret_cast<const char*>(&start_chunk), sizeof(int32_t));
        out.write(reinterpret_cast<const char*>(&chunk_count), sizeof(int32_t));
    }
}

void TimeWindowDirectory::load(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("Failed to read: " + path);
    }
    uint32_t magic = 0;
    int32_t version = 0;
    in.read(reinterpret_cast<char*>(&magic), sizeof(uint32_t));
    in.read(reinterpret_cast<char*>(&version), sizeof(int32_t));
    if (magic != kTwMagic || version != kTwVersion) {
        throw std::runtime_error("Time window directory version mismatch: " + path);
    }
    int32_t count = 0;
    in.read(reinterpret_cast<char*>(&count), sizeof(int32_t));
    windows_.clear();
    windows_.reserve(count);
    for (int32_t i = 0; i < count; ++i) {
        TimeWindowMeta meta{};
        int32_t window_id = 0;
        int64_t t_start = 0;
        int64_t t_end = 0;
        int32_t start_chunk = 0;
        int32_t chunk_count = 0;
        in.read(reinterpret_cast<char*>(&window_id), sizeof(int32_t));
        in.read(reinterpret_cast<char*>(&t_start), sizeof(int64_t));
        in.read(reinterpret_cast<char*>(&t_end), sizeof(int64_t));
        in.read(reinterpret_cast<char*>(&start_chunk), sizeof(int32_t));
        in.read(reinterpret_cast<char*>(&chunk_count), sizeof(int32_t));
        meta.window_id = window_id;
        meta.t_start = t_start;
        meta.t_end = t_end;
        meta.start_chunk = start_chunk;
        meta.chunk_count = chunk_count;
        windows_.push_back(meta);
    }
}

std::size_t TimeWindowDirectory::size() const {
    return windows_.size();
}

// window_id 在 seal_buffer_() 里是严格从 0 递增分配、且按顺序 append 的，
// 因此 window_id 直接等于 windows_ 内部数组下标，O(1) 定位。
TimeWindowMeta TimeWindowDirectory::window_at(int window_id) const {
    if (window_id < 0 || window_id >= static_cast<int>(windows_.size())) {
        throw std::out_of_range("TimeWindowDirectory::window_at: bad window_id " +
                                 std::to_string(window_id));
    }
    return windows_[window_id];
}
