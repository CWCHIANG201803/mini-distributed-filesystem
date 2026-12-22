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
    const std::string& filename, int32_t chunk_index,
    const std::string& old_handle) {
  CloneKey clone_key{filename, chunk_index};
  std::shared_ptr<std::promise<std::string>> promise;
  std::shared_future<std::string> future;
  {
    std::lock_guard<std::mutex> lock(mtx_);

    // 1. 防禦併發：如果已經有其他 Client 觸發了這個 Chunk 的
    // CoW，直接回傳共用的 Future

    auto it = active_clones_.find(clone_key);
    if (it != active_clones_.end()) {
      return it->second.future;
    }

    // 2. 首次觸發，建立 Promise/Future 組合
    promise = std::make_shared<std::promise<std::string>>();
    future = promise->get_future();
    active_clones_[clone_key] = CloneContext{promise, future, {}, {}};
  }

  // 3. 啟動非同步協程 (Fire and Forget)
  CoWProcessCoroutine(std::move(clone_key), old_handle);
  return future;
}

void CoWCoordinator::FailBeforeDispatch(const CloneKey& clone_key) {
  std::shared_ptr<std::promise<std::string>> promise_to_resolve;
  {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = active_clones_.find(clone_key);
    if (it != active_clones_.end()) {
      promise_to_resolve = it->second.promise;
      active_clones_.erase(it);
    }
  }
  // call set_value after mutex is released to prevent potential deadlock
  if (promise_to_resolve) {
    promise_to_resolve->set_value("");
  }
}

// why do we need to pass old_handle?
// 1. confirm the lease of old handle
// 2. get the list of replicas --> allocate new chunk
// 3. essential item in the CloneChunk
// old_handle --> list of replicates --> new_handle
Task CoWCoordinator::CoWProcessCoroutine(CloneKey key, std::string old_handle) {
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
    FailBeforeDispatch(key);
    co_return;
  }

  // 在相同的伺服器上配發新 Chunk (Data Locality: 讓 ChunkServer
  // 可以直接做本地硬碟拷貝)
  const auto& replicas = replicas_opt.value();
  std::string new_handle = chunk_manager_->AllocateNewChunk(replicas);
  if (new_handle.empty()) {
    LOG_ERROR("[CoWCoordinator] Failed to allocate new chunk for CoW.");
    FailBeforeDispatch(key);
    co_return;
  }

  std::unordered_set<std::string> target_replicas(replicas.begin(),
                                                  replicas.end());

  {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = active_clones_.find(key);
    if (it == active_clones_.end()) {
      co_return;
    }
    it->second.expected_replicas = target_replicas;
    clone_task_map_[new_handle] = key;
  }

  LOG_INFO("[CoWCoordinator] Allocated new chunk "
           << new_handle << " for CoW. Fan-out RPC to "
           << target_replicas.size() << " replicas.");

  // 🌟 Fan-Out：向所有目標 Replica 併發派發本地 Clone RPC
  for (const auto& target_ip : target_replicas) {
    SendCloneRpcAsync(old_handle, new_handle, target_ip);
  }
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
      OnReportCloneComplete(new_handle, target_ip, false);
    }
  });
}

void CoWCoordinator::OnReportCloneComplete(const std::string& new_handle,
                                           const std::string& chunkserver_id,
                                           bool success) {
  std::shared_ptr<std::promise<std::string>> promise_to_resolve;
  std::string result_handle;
  bool should_reclaim_new_handle = false;

  {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = clone_task_map_.find(new_handle);
    if (it == clone_task_map_.end()) {
      return;  // 可能已處理過或無效
    }

    const CloneKey& clone_key = it->second;
    auto active_it = active_clones_.find(clone_key);
    if (active_it == active_clones_.end()) {
      clone_task_map_.erase(it);
      return;
    }
    auto& ctx = active_it->second;

    if (!success) {
      LOG_ERROR("[CoWCoordinator] Replica " << chunkserver_id
                                            << " failed to clone " << new_handle
                                            << ". Aborting CoW.");
      promise_to_resolve = ctx.promise;
      result_handle = "";

      should_reclaim_new_handle = true;
      // to prevent calling promise.set_value() repeatedly as multiple chunk
      // servers report fail.
      clone_task_map_.erase(it);
      active_clones_.erase(active_it);
    } else {
      // 防呆：忽略不在預期名單內的異常回報
      if (ctx.expected_replicas.count(chunkserver_id) == 0) {
        LOG_WARN("[CoWCoordinator] Ignored unexpected ReportCloneComplete from "
                 << chunkserver_id << " for " << new_handle);
        return;
      }

      ctx.completed_replicas.insert(chunkserver_id);
      LOG_INFO("[CoWCoordinator] Replica "
               << chunkserver_id << " completed clone for " << new_handle
               << " (" << ctx.completed_replicas.size() << "/"
               << ctx.expected_replicas.size() << ")");

      // 🌟 Barrier 判斷：所有 Replica 皆回報成功才放行
      if (ctx.completed_replicas.size() == ctx.expected_replicas.size()) {
        promise_to_resolve = ctx.promise;
        result_handle = new_handle;
        clone_task_map_.erase(it);
        active_clones_.erase(active_it);
      }
    }
  }

  // make operation outside of the lock
  if (should_reclaim_new_handle) {
    chunk_manager_->DecrementRefCount({new_handle});
  }

  // 狀態 3: COMPLETED (喚醒所有卡在 GetChunkLocation 的 Client)
  // call set_value after mutex is released to prevent potential deadlock
  if (promise_to_resolve) {
    promise_to_resolve->set_value(result_handle);
  }
}

}  // namespace mini_fs