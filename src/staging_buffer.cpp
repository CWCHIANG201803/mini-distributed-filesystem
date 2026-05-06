#include "staging_buffer.h"

#include <memory>
#include <mutex>
#include <shared_mutex>

namespace mini_fs {

void StagingBuffer::Put(const std::string& data_id, const std::string& data) {
  std::unique_lock lock(mutex_);  // 寫入鎖 (獨佔)
  buffer_[data_id] = {data, std::chrono::steady_clock::now()};
}

std::optional<std::string> StagingBuffer::Get(
    const std::string& data_id) const {
  std::shared_lock lock(mutex_);  // 讀取鎖 (共享)
  auto it = buffer_.find(data_id);
  if (it != buffer_.end()) {
    return it->second.data;
  }
  return std::nullopt;
}

void StagingBuffer::Remove(const std::string& data_id) {
  std::unique_lock lock(mutex_);  // 寫入鎖 (獨佔)
  buffer_.erase(data_id);
}

size_t StagingBuffer::CleanupExpiredData(int timeout_seconds) {
  std::unique_lock lock(mutex_);  // 寫入鎖 (獨佔)
  size_t removed_count = 0;
  auto now = std::chrono::steady_clock::now();

  // C++11 之後標準的 map 條件刪除寫法
  for (auto it = buffer_.begin(); it != buffer_.end();) {
    auto duration = std::chrono::duration_cast<std::chrono::seconds>(
                        now - it->second.timestamp)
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

}  // namespace mini_fs