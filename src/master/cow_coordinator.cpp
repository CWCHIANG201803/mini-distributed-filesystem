#include "cow_coordinator.h"

#include <thread>

#include "utils/logger.h"

namespace mini_fs {

CoWCoordinator::CoWCoordinator(ChunkManager* chunk_manager,
                               MasterChunkServerCommunicator* cs_comm,
                               CoroutineTimerQueue* timer_queue,
                               ThreadPool& thread_pool,
                               std::function<TimePoint()> time_provider)
    : chunk_manager_(chunk_manager),
      cs_comm_(cs_comm),  // master --> chunk server
      timer_queue_(timer_queue),
      thread_pool_(thread_pool),
      time_provider_(std::move(time_provider)) {}

std::shared_future<std::string> CoWCoordinator::WaitForClone(
    const std::string& old_handle) {
  std::lock_guard<std::mutex> lock(mtx_);

  // 1. 防禦併發：如果已經有其他 Client 觸發了這個 Chunk 的 CoW，直接回傳共用的
  // Future
  auto it = active_clones_.find(old_handle);
  if (it != active_clones_.end()) {
    return it->second.future;
  }

  // 2. 首次觸發，建立 Promise/Future 組合
  auto promise = std::make_shared<std::promise<std::string>>();
  std::shared_future<std::string> future = promise->get_future();
  active_clones_[old_handle] = {promise, future};

  // 3. 啟動非同步協程 (Fire and Forget)
  CoWProcessCoroutine(old_handle, promise);

  return future;
}

Task CoWCoordinator::CoWProcessCoroutine(
    std::string old_handle,
    std::shared_ptr<std::promise<std::string>> promise) {
  // 狀態 1: PENDING_LEASE (等待租約過期)
  auto lease_opt = chunk_manager_->GetLease(old_handle);
  if (lease_opt.has_value() && time_provider_() < lease_opt->expiration_time) {
    LOG_INFO("[CoWCoordinator] Chunk "
             << old_handle << " is active. Co-waiting for lease expiration.");
    co_await WaitUntil(lease_opt->expiration_time, timer_queue_,
                       time_provider_);
  }

  // 狀態 2: CLONING (準備配發新 Chunk)
  auto replicas_opt = chunk_manager_->GetReplicas(old_handle);
  if (!replicas_opt.has_value() || replicas_opt->empty()) {
    LOG_ERROR("[CoWCoordinator] No replicas found for " << old_handle);
    promise->set_value("");  // 回傳空字串代表失敗
    co_return;
  }

  // 在相同的伺服器上配發新 Chunk (Data Locality: 讓 ChunkServer
  // 可以直接做本地硬碟拷貝)
  std::string new_handle =
      chunk_manager_->AllocateNewChunk(replicas_opt.value());

  if (new_handle.empty()) {
    LOG_ERROR("[CoWCoordinator] Failed to allocate new chunk for CoW.");
    promise->set_value("");
    co_return;
  }

  {
    std::lock_guard<std::mutex> lock(mtx_);
    clone_task_map_[new_handle] = old_handle;
  }

  LOG_INFO("[CoWCoordinator] Allocated new chunk " << new_handle
                                                   << " for CoW. Sending RPC.");

  // 發出 RPC (使用第一台作為 Target)
  SendCloneRpcAsync(old_handle, new_handle, replicas_opt.value()[0]);
}

void CoWCoordinator::SendCloneRpcAsync(std::string old_handle,
                                       std::string new_handle,
                                       std::string target_ip) {
  // 🌟 將 RPC 任務拋入 ThreadPool
  thread_pool_.Enqueue([this, old_handle, new_handle, target_ip]() {
    mini_fs::CloneChunkRequest req;
    req.set_original_chunk_handle(old_handle);
    req.set_new_chunk_handle(new_handle);

    mini_fs::CloneChunkReply reply;
    grpc::ClientContext context;
    // 限制 RPC Timeout，避免 ThreadPool 的 Worker 卡死
    context.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::seconds(5));

    grpc::Status status =
        cs_comm_->CloneChunk(&context, target_ip, req, &reply);

    if (!status.ok() || !reply.success()) {
      LOG_ERROR("[CoWCoordinator] CloneChunk RPC failed for "
                << new_handle << ". Error: " << status.error_message());
      // 觸發失敗回呼，讓 GetChunkLocation 那端解除阻塞並回傳錯誤
      OnReportCloneComplete(new_handle, false);
    }
  });
}

void CoWCoordinator::OnReportCloneComplete(const std::string& new_handle,
                                           bool success) {
  std::shared_ptr<std::promise<std::string>> promise_to_resolve;
  std::string old_handle;

  {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = clone_task_map_.find(new_handle);
    if (it == clone_task_map_.end()) return;  // 可能已處理過或無效

    old_handle = it->second;
    clone_task_map_.erase(it);

    auto active_it = active_clones_.find(old_handle);
    if (active_it != active_clones_.end()) {
      promise_to_resolve = active_it->second.promise;
      active_clones_.erase(active_it);  // 任務完成，移出活躍列表
    }
  }

  // 狀態 3: COMPLETED (喚醒所有卡在 GetChunkLocation 的 Client)
  if (promise_to_resolve) {
    LOG_INFO("[CoWCoordinator] CoW completed for " << old_handle << " -> "
                                                   << new_handle);
    promise_to_resolve->set_value(success ? new_handle : "");
  }
}

}  // namespace mini_fs