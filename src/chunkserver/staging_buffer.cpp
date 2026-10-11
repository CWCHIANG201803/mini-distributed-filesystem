#include "staging_buffer.h"

#include <memory>
#include <mutex>
#include <shared_mutex>

namespace mini_fs {

StagingBuffer::StagingBuffer()
    : sweeper_thread_([this](std::stop_token st) { SweeperLoop(st); }) {}

void StagingBuffer::Put(const std::string& data_id, const std::string& data,
                        std::chrono::steady_clock::time_point current_time) {
  std::unique_lock lock(mutex_);
  // 🌟 使用外部傳入的時間，而不是寫死的 now()
  auto it = buffer_.find(data_id);
  if (it == buffer_.end()) {
    buffer_.emplace(data_id, StagedData{data, current_time, current_time});
    return;
  }
  it->second.data = data;
  it->second.last_accessed_time = current_time;
}

std::optional<std::string> StagingBuffer::Get(const std::string& data_id) {
  std::unique_lock lock(mutex_);
  auto it = buffer_.find(data_id);
  if (it != buffer_.end()) {
    it->second.last_accessed_time = std::chrono::steady_clock::now();
    return it->second.data;
  }
  return std::nullopt;
}

void StagingBuffer::Remove(const std::string& data_id) {
  std::unique_lock lock(mutex_);  // 寫入鎖 (獨佔)
  buffer_.erase(data_id);
}

size_t StagingBuffer::CleanupExpiredData(
    int timeout_seconds, std::chrono::steady_clock::time_point current_time) {
  std::unique_lock lock(mutex_);
  size_t removed_count = 0;

  for (auto it = buffer_.begin(); it != buffer_.end();) {
    // 🌟 用傳進來的 current_time 減去當初存入的時間
    auto duration = std::chrono::duration_cast<std::chrono::seconds>(
                        current_time - it->second.last_accessed_time)
                        .count();

    if (duration > timeout_seconds) {
      it = buffer_.erase(it);
      removed_count++;
    } else {
      ++it;
    }
  }
  return removed_count;
}

void StagingBuffer::SweeperLoop(std::stop_token stop_token) {
  while (!stop_token.stop_requested()) {
    CleanupExpiredData(60);
    std::unique_lock<std::mutex> lock(sweeper_mutex_);
    cv_sweeper_.wait_for(
        lock, stop_token, std::chrono::seconds(1),
        [&stop_token]() { return stop_token.stop_requested(); });
  }
}

}  // namespace mini_fs