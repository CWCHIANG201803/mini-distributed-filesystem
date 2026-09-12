#pragma once

#include <chrono>
#include <condition_variable>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>

namespace mini_fs {

// 定義單筆暫存資料的結構
struct StagedData {
  std::string data;
  std::chrono::steady_clock::time_point record_established_time;
  std::chrono::steady_clock::time_point last_accessed_time;
};

class StagingBuffer {
 public:
  StagingBuffer();
  ~StagingBuffer() = default;

  // 不允許複製，避免不小心複製整個巨型 Buffer
  StagingBuffer(const StagingBuffer&) = delete;
  StagingBuffer& operator=(const StagingBuffer&) = delete;

  // 將資料放入中繼區 (Client PushData 時呼叫)
  void Put(const std::string& data_id, const std::string& data,
           std::chrono::steady_clock::time_point current_time =
               std::chrono::steady_clock::now());

  // 取得暫存資料 (準備寫入硬碟時呼叫)
  std::optional<std::string> Get(const std::string& data_id);

  // 資料寫入完成後，從中繼區移除
  void Remove(const std::string& data_id);

  // 清理過期資料 (防止 Memory Leak)
  size_t CleanupExpiredData(int timeout_seconds,
                            std::chrono::steady_clock::time_point current_time =
                                std::chrono::steady_clock::now());

 private:
  void SweeperLoop(std::stop_token stop_token);
  // 讀寫鎖：允許多人同時 Get，但 Put/Remove 時獨佔
  mutable std::mutex mutex_;
  std::unordered_map<std::string, StagedData> buffer_;
  std::condition_variable_any cv_sweeper_;
  mutable std::mutex sweeper_mutex_;
  std::jthread sweeper_thread_;
};

}  // namespace mini_fs