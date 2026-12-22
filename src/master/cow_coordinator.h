#ifndef MINI_FS_COW_COORDINATOR_H_
#define MINI_FS_COW_COORDINATOR_H_

#include <coroutine>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>  // 🌟 新增

#include "chunk_manager.h"
#include "coroutine_timer_queue.h"
#include "network/master_communicator.h"
#include "utils/task.h"
#include "utils/thread_pool.h"

namespace mini_fs {

struct CloneKey {
  std::string filename;
  int32_t chunk_index;

  bool operator==(const CloneKey&) const = default;
};

struct CloneKeyHash {
  size_t operator()(const CloneKey& k) const noexcept {
    size_t h1 = std::hash<std::string>{}(k.filename);
    size_t h2 = std::hash<int32_t>{}(k.chunk_index);
    return h1 ^ (h2 + 0x9e3779b9 + (h1 << 6) + (h1 >> 2));
  }
};

struct CloneContext {
  std::shared_ptr<std::promise<std::string>> promise;
  std::shared_future<std::string> future;
  std::unordered_set<std::string> expected_replicas;  // 🌟 預期要複製的節點名單
  std::unordered_set<std::string>
      completed_replicas;  // 🌟 已回報成功的節點（去重）
};

class CoWCoordinator {
 public:
  CoWCoordinator(ChunkManager* chunk_manager,
                 MasterChunkServerCommunicator* cs_comm,
                 CoroutineTimerQueue* timer_queue, ThreadPool& thread_pool,
                 std::function<TimePoint()> time_provider);

  // 給 GetChunkLocation 呼叫：回傳 future 讓 gRPC 執行緒可以阻塞等待
  std::shared_future<std::string> WaitForClone(const std::string& filename,
                                               int32_t chunk_index,
                                               const std::string& old_handle);
  // 給 ReportCloneComplete RPC 回呼使用
  void OnReportCloneComplete(const std::string& new_handle,
                             const std::string& chunkserver_id, bool success);

 private:
  // 協程本體：負責等待 Lease 過期並啟動 Clone
  Task CoWProcessCoroutine(CloneKey key, std::string old_handle);

  // 非同步發送 RPC，避免阻塞 Timer 執行緒
  void SendCloneRpcAsync(std::string old_handle, std::string new_handle,
                         std::string target_ip);

  // 🌟 統一處理配發前失敗的清理，避免 active_clones_ 洩漏
  void FailBeforeDispatch(const CloneKey& clone_key);

  std::mutex mtx_;
  // 併發防禦 (Deduplication)：old_handle -> Context
  std::unordered_map<CloneKey, CloneContext, CloneKeyHash> active_clones_;
  // 反向查找表：用於 Report 回呼時找回 old_handle (new_handle -> old_handle)
  std::unordered_map<std::string, CloneKey> clone_task_map_;

  ChunkManager* chunk_manager_;
  MasterChunkServerCommunicator* cs_comm_;
  CoroutineTimerQueue* timer_queue_;
  ThreadPool& thread_pool_;
  std::function<TimePoint()> time_provider_;
};

}  // namespace mini_fs
#endif