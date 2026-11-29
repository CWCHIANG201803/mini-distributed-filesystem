#include "chunkserver.h"

#include <thread>

#include "utils/constants.h"
#include "utils/logger.h"

namespace mini_fs {

ChunkServer::ChunkServer(
    std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
    std::unique_ptr<ChunkServerPeerCommunicator> peer_comm,
    const std::string& serverAddress, std::shared_ptr<IFileSystem> fs,
    TimeProvider time_provider, uint32_t io_thread_count,
    uint64_t lease_ttl_seconds)
    : master_comm_(std::move(master_comm)),
      peer_comm_(std::move(peer_comm)),
      serverAddress_(serverAddress),
      fs_(fs),
      time_provider_(std::move(time_provider)),
      lease_ttl_seconds_(lease_ttl_seconds) {
  LOG_INFO("[ChunkServer] Init the chunk server " << serverAddress_);

  for (uint32_t i = 0; i < io_thread_count; ++i) {
    io_workers_.emplace_back([this](std::stop_token st) { IOWorkerLoop(st); });
  }
}

bool ChunkServer::SendHeartbeatOnce() {
  ::grpc::ClientContext context;
  mini_fs::HeartbeatRequest req;
  req.set_chunkserver_id(serverAddress_);

  mini_fs::HeartbeatReply rep;

  {
    std::unique_lock<std::shared_mutex> lock(lease_mtx_);
    for (auto active_primary_lease : active_primary_leases_) {
      req.add_request_lease_extensions(active_primary_lease.first);
    }
  }

  ::grpc::Status status = master_comm_->SendHeartbeat(&context, req, &rep);
  if (!status.ok()) {
    LOG_INFO("[ChunkServer] Fail to connect to the master! Retrying in 5s...");
    return false;
  }

  if (!rep.success()) {
    return false;
  }

  if (rep.orphan_chunks_size() > 0) {
    LOG_INFO("[ChunkServer] Received garbage collection command for "
             << rep.orphan_chunks_size() << " chunks.");
    for (int i = 0; i < rep.orphan_chunks_size(); i++) {
      const std::string orphan_handle = rep.orphan_chunks(i);
      fs_->DeleteChunk(orphan_handle);
    }
  }

  {
    // create a new unordered_map and later exchange!
    std::unordered_map<std::string, std::chrono::steady_clock::time_point>
        next_leases;
    auto new_expire_time = std::chrono::steady_clock::now() +
                           std::chrono::seconds(lease_ttl_seconds_);

    for (const auto& granted_chunk : rep.granted_lease_extensions()) {
      next_leases[granted_chunk] = new_expire_time;
    }

    {
      std::unique_lock<std::shared_mutex> lock(lease_mtx_);
      active_primary_leases_ = std::move(next_leases);
    }
  }

  return true;
}

void ChunkServer::Start() {
  LOG_INFO("[ChunkServer] the server " << serverAddress_
                                       << " run start to send heartbeat msg!");
  // 使用 Lambda 代理以突破 private 權限限制
  heartbeat_thread_ =
      std::jthread([this](std::stop_token st) { HeartbeatLoop(st); });
}

void ChunkServer::HeartbeatLoop(std::stop_token stop_token) {
  while (!stop_token.stop_requested()) {
    SendHeartbeatOnce();

    std::unique_lock<std::mutex> lock(heartbeat_mutex_);
    // 可中斷的 5 秒休眠
    bool stopped = cv_heartbeat_.wait_for(
        lock, stop_token, std::chrono::seconds(5),
        [&stop_token]() { return stop_token.stop_requested(); });

    if (stopped) {
      break;
    }
  }
}

void ChunkServer::Stop() { heartbeat_thread_.request_stop(); }

::grpc::Status ChunkServer::GrantLease(
    ::grpc::ServerContext* context, const ::mini_fs::GrantLeaseRequest* request,
    ::mini_fs::GrantLeaseReply* response) {
  std::string chunk_handle = request->chunk_handle();
  int32_t duration_sec = request->lease_duration_seconds();

  // 檢查 input 是否有效 (防呆)
  if (chunk_handle.empty() || duration_sec <= 0) {
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "Invalid lease request");
  }

  {
    std::unique_lock<std::shared_mutex> lock(lease_mtx_);
    auto local_expiration =
        time_provider_() + std::chrono::seconds(duration_sec);

    active_primary_leases_[chunk_handle] = local_expiration;
  }

  LOG_INFO("[ChunkServer] Successfully granted Primary lease for chunk: "
           << chunk_handle);

  // 🌟 這裡設為 true，測試就會綠燈了！
  response->set_success(true);
  return ::grpc::Status::OK;
}

::grpc::Status ChunkServer::WriteChunk(
    ::grpc::ServerContext* context, const ::mini_fs::WriteChunkRequest* request,
    ::mini_fs::WriteChunkReply* response) {
  auto staged_data_opt = stag_buffer_.Get(request->data_id());
  if (!staged_data_opt.has_value()) {
    LOG_ERROR("[ChunkServer] Data ID not found in staging buffer: "
              << request->data_id());
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Staged data not found or expired");
  }

  std::string chunk_handle = request->chunk_handle();

  {
    std::shared_lock<std::shared_mutex> lock(lease_mtx_);
    auto it = active_primary_leases_.find(chunk_handle);
    if (it == active_primary_leases_.end() || time_provider_() >= it->second) {
      // the chunk by the client is not granted by the
      // master or expired.
      LOG_ERROR("Rejecting write for " << chunk_handle
                                       << " - Not primary or lease expired.");

      // 回傳 PERMISSION_DENIED 或 UNAVAILABLE，強制 Client 放棄這次寫入
      return ::grpc::Status(::grpc::StatusCode::PERMISSION_DENIED,
                            "Not the active primary or lease expired");
    }
  }

  // 呼叫介面，不用管底層怎麼實作！
  bool success =
      fs_->WriteFile(chunk_handle, request->offset(), staged_data_opt.value());

  response->set_success(success);
  if (success) {
    response->set_bytes_written(staged_data_opt.value().size());
    stag_buffer_.Remove(request->data_id());
  }
  return ::grpc::Status::OK;
}

::grpc::Status ChunkServer::ReadChunk(
    ::grpc::ServerContext* context, const ::mini_fs::ReadChunkRequest* request,
    ::mini_fs::ReadChunkReply* response) {
  // (be aware of integration test!
  std::string out_data;
  bool success = fs_->ReadChunkData(request->chunk_handle(), request->offset(),
                                    request->length(), out_data);

  if (out_data.empty()) {
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Result is empty. Not found");
  }

  if (!success) {
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND, "Read chunk failed.");
  }

  response->set_success(true);
  response->set_data(out_data);
  return ::grpc::Status::OK;
}

::grpc::Status ChunkServer::PushData(
    ::grpc::ServerContext* context,
    ::grpc::ServerReader<::mini_fs::PushDataRequest>* reader,
    ::mini_fs::PushDataReply* response) {
  // 🌟 將 gRPC 的 Reader 操作，包裝成 C++ 的 Lambda 函數
  auto read_func = [reader](mini_fs::PushDataRequest* req) {
    return reader->Read(req);
  };

  // 轉交給 Testable 的核心邏輯
  return PushDataInternal(read_func, response);
}

::grpc::Status ChunkServer::PushDataInternal(
    std::function<bool(mini_fs::PushDataRequest*)> read_next,
    ::mini_fs::PushDataReply* response) {
  mini_fs::PushDataRequest request;
  size_t total_bytes = 0;
  std::unique_ptr<IPushDataStream> downstream_pipe = nullptr;

  // 🌟 呼叫注入進來的讀取函數 (取代了原本的 reader->Read)
  while (read_next(&request)) {
    if (request.chunk_handle().empty() || request.data_id().empty()) {
      response->set_success(false);
      return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                            "The request input is incomplete");
    }

    if (request.data().size() > mini_fs::constants::chunkserver::kChunkSize) {
      LOG_ERROR("[ChunkServer] Client tried to push oversized data.");
      response->set_success(false);
      return ::grpc::Status(::grpc::StatusCode::OUT_OF_RANGE,
                            "Data size exceeds maximum allowed size.");
    }

    stag_buffer_.Put(request.data_id(), request.data());
    total_bytes += request.data().size();

    if (request.downstream_replicas_size() > 0) {
      if (!downstream_pipe) {
        std::string next_target = request.downstream_replicas(0);
        downstream_pipe = peer_comm_->OpenPushDataStream(next_target);
        LOG_INFO("[ChunkServer] Opened pipeline stream to " << next_target);
      }

      mini_fs::PushDataRequest forward_request;
      forward_request.set_chunk_handle(request.chunk_handle());
      forward_request.set_data_id(request.data_id());
      forward_request.set_data(request.data());

      for (int i = 1; i < request.downstream_replicas_size(); ++i) {
        forward_request.add_downstream_replicas(request.downstream_replicas(i));
      }

      if (!downstream_pipe->Write(forward_request)) {
        LOG_ERROR("[ChunkServer] Failed to write to downstream pipe!");
        return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                              "Pipeline broken");
      }
    }
  }

  // 當上一站傳完時，我們也關閉通往下一站的水管
  if (downstream_pipe) {
    grpc::Status status = downstream_pipe->Finish();
    if (!status.ok()) {
      return status;
    }
  }

  response->set_success(true);
  response->set_bytes_written(total_bytes);

  LOG_INFO("[ChunkServer] Successfully processed PushData Stream!");
  return ::grpc::Status::OK;
}

::grpc::Status ChunkServer::CloneChunk(
    ::grpc::ServerContext* context, const ::mini_fs::CloneChunkRequest* request,
    ::mini_fs::CloneChunkReply* response) {
  std::string src_handle = request->original_chunk_handle();
  std::string dest_handle = request->new_chunk_handle();

  if (src_handle.empty() || dest_handle.empty()) {
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "Missing chunk handles");
  }

  // --- 🛡️ 深度防禦：確保來源 Chunk 處於唯讀狀態 (沒有活躍的 Lease) ---
  {
    std::shared_lock<std::shared_mutex> lock(lease_mtx_);
    auto it = active_primary_leases_.find(src_handle);
    if (it != active_primary_leases_.end() && time_provider_() < it->second) {
      LOG_ERROR("[ChunkServer] Rejecting CloneChunk for "
                << src_handle
                << " - Local lease is still active. Master and ChunkServer out "
                   "of sync!");
      return ::grpc::Status(::grpc::StatusCode::FAILED_PRECONDITION,
                            "Chunk is still actively leased");
    }
  }

  // 🌟 Command Pattern: 透過 Lambda 捕獲狀態，將執行邏輯完全封裝
  auto task = [this, src_handle, dest_handle]() {
    LOG_INFO("[ChunkServer IO] Start cloning " << src_handle << " to "
                                               << dest_handle);

    // 1. 執行耗時的硬碟 I/O
    bool success = this->fs_->CloneChunk(src_handle, dest_handle);

    LOG_INFO("[ChunkServer IO] " << (success ? "Successfully" : "Failed")
                                 << " to clone " << src_handle << " to "
                                 << dest_handle);

    // 2. 執行回報邏輯
    ::grpc::ClientContext ctx;
    mini_fs::ReportCloneCompleteRequest rep_req;
    rep_req.set_chunkserver_id(this->serverAddress_);
    rep_req.set_new_chunk_handle(dest_handle);
    rep_req.set_success(success);

    mini_fs::ReportCloneCompleteReply rep_reply;
    ::grpc::Status status =
        this->master_comm_->ReportCloneComplete(&ctx, rep_req, &rep_reply);

    if (!status.ok()) {
      LOG_ERROR("[ChunkServer IO] Failed to report clone completion for "
                << dest_handle);
    }
  };

  // 將打包好的任務推入佇列，立即返回
  EnqueueIOTask(std::move(task));

  response->set_success(true);
  return ::grpc::Status::OK;
}

// 🌟 推入任務
void ChunkServer::EnqueueIOTask(std::function<void()> task) {
  {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    io_queue_.push(std::move(task));
  }
  queue_cv_.notify_one();
}

// 🌟 極致純粹的 Worker Loop (consumer)
void ChunkServer::IOWorkerLoop(std::stop_token stoken) {
  while (!stoken.stop_requested()) {
    std::function<void()> task;

    {
      std::unique_lock<std::mutex> lock(queue_mutex_);
      // 收到 stop_requested 時自動喚醒並回傳 false
      bool wait_success =
          queue_cv_.wait(lock, stoken, [this]() { return !io_queue_.empty(); });

      if (!wait_success) {
        break;
      }

      task = std::move(io_queue_.front());
      io_queue_.pop();
    }

    // Worker 脫離 lock 範圍後，只負責無腦執行 ()
    // 它完全不需要知道 fs_ 或 master_comm_ 的存在
    if (task) {
      task();
    }
  }
}

}  // namespace mini_fs