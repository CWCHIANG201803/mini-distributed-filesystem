#include "master.h"

#include <random>
#include <thread>

#include "network/master_communicator.h"
#include "utils/logger.h"
#include "utils/utils.h"

namespace mini_fs {

Master::Master(std::unique_ptr<IWALManager> wal_manager,
               std::unique_ptr<MasterChunkServerCommunicator> cs_comm,
               bool run_background_threads, uint64_t trash_ttl_seconds,
               uint64_t lease_ttl_seconds, TimeProvider time_provider)
    : wal_manager_(std::move(wal_manager)),
      cs_comm_(std::move(cs_comm)),
      run_background_threads_(run_background_threads),
      trash_ttl_seconds_(trash_ttl_seconds),
      lease_ttl_seconds_(lease_ttl_seconds),
      time_provider_(std::move(time_provider)) {
  LOG_INFO("[Master] Init the master");
  root_ = std::make_unique<MetadataNode>();
  root_->type = NodeType::DIRECTORY;

  {
    std::vector<mini_fs::WALRecord> records = wal_manager_->ReplayLogs();
    int count = 0;
    for (const mini_fs::WALRecord& record : records) {
      switch (record.action()) {
        case mini_fs::WALRecord::ACTION_CREATE_FILE: {
          if (record.file_name().empty()) continue;

          MetadataNode* node = namespace_manager_.FindNode(record.file_name());
          if (!node) {
            node = namespace_manager_.CreateNode(record.file_name(),
                                                 NodeType::FILE);
          }
          if (!node) continue;

          if (record.chunk_handle().empty()) continue;
          node->chunk_handles.push_back(record.chunk_handle());

          std::vector<std::string> replicas;
          for (int i = 0; i < record.replica_locations_size(); ++i) {
            replicas.push_back(record.replica_locations(i));
          }
          chunk_manager_.RestoreChunk(record.chunk_handle(), replicas);

          count++;
          break;
        }
        case mini_fs::WALRecord::ACTION_CREATE_SNAPSHOT: {
          std::vector<std::string> copied_chunks;
          bool success = namespace_manager_.CreateSnapshot(
              record.file_name(), record.target_path(), copied_chunks);
          if (!success || copied_chunks.empty()) continue;

          chunk_manager_.IncrementRefCount(copied_chunks);
          chunk_manager_.MarkSnapshotPending(copied_chunks);

          break;
        }
        case mini_fs::WALRecord::ACTION_UPDATE_CHUNK_HANDLE: {
          MetadataNode* node = namespace_manager_.FindNode(record.file_name());
          if (!node || record.chunk_handle().empty() ||
              record.chunk_index() < 0 ||
              static_cast<size_t>(record.chunk_index()) >=
                  node->chunk_handles.size()) {
            continue;
          }

          std::string old_handle = node->chunk_handles[record.chunk_index()];

          {
            std::vector<std::string> replicas;
            for (int i = 0; i < record.replica_locations_size(); ++i) {
              replicas.push_back(record.replica_locations(i));
            }
            chunk_manager_.RestoreChunk(record.chunk_handle(), replicas);
          }

          if (!namespace_manager_.UpdateChunkHandle(record.file_name(),
                                                    record.chunk_index(),
                                                    record.chunk_handle())) {
            continue;
          }
          chunk_manager_.DecrementRefCount({old_handle});
          break;
        }
        default:
          break;
      };
      count++;
    }

    LOG_INFO("[Master] Successfully recovered " << count
                                                << " records from WAL.");
  }

  cow_coordinator_ = std::make_unique<CoWCoordinator>(
      &chunk_manager_, cs_comm_.get(), &timer_queue_, rpc_thread_pool_,
      time_provider_);

  if (run_background_threads_) {
    sweeper_thread_ =
        std::jthread([this](std::stop_token st) { SweeperLoop(st); });
    LOG_INFO("[Master] Background sweeper thread started.");
  }
}

// void mini_fs::Master::RecoverByWALRecords()  // the wal manager replays log

mini_fs::Master::Master(const std::string& wal_path,
                        std::unique_ptr<MasterChunkServerCommunicator> cs_comm,
                        bool run_background_threads, uint64_t trash_ttl_seconds,
                        uint64_t lease_ttl_seconds, TimeProvider time_provider)
    : Master(std::make_unique<WALManager>(wal_path),
             cs_comm ? std::move(cs_comm)
                     : std::make_unique<GrpcMasterChunkServerCommunicator>(),
             run_background_threads, trash_ttl_seconds, lease_ttl_seconds,
             time_provider) {}

void Master::SweeperLoop(std::stop_token stop_token) {
  // const uint64_t TTL_SECONDS = 60;
  // work first and then sleep
  // why? need to precisely evaluate the next expiration time.
  while (!stop_token.stop_requested()) {
    SweepOnce();

    uint64_t next_expiry =
        namespace_manager_.GetNextTrashExpiryTime(trash_ttl_seconds_);
    std::chrono::seconds sleep_duration =
        mini_fs::utils::UpdateSleepDuration(next_expiry, 5);

    std::unique_lock<std::mutex> lock(sweeper_mutex_);
    bool stopped = cv_sweeper_.wait_for(
        lock, stop_token, sleep_duration,
        [&stop_token]() { return stop_token.stop_requested(); });
    if (stopped) {
      break;
    }
  }
}

Master::~Master() {
  sweeper_thread_.request_stop();
  cv_sweeper_.notify_all();
  if (sweeper_thread_.joinable()) {
    sweeper_thread_.join();
  }

  rpc_thread_pool_.Shutdown();
}

void Master::SweepOnce() {
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    auto now = time_provider_();  // 提取到迴圈外，效能更好

    for (auto it = chunk_server_info_.begin();
         it != chunk_server_info_.end();) {
      auto& info = it->second;
      auto duration = std::chrono::duration_cast<std::chrono::seconds>(
                          now - info.last_heartbeat)
                          .count();

      // 狀態機：ALIVE -> STALE
      if (info.state == ServerState::ALIVE && duration >= 10) {
        info.state = ServerState::STALE;
      }

      // 狀態機：STALE -> DEAD -> 移除
      if ((info.state == ServerState::STALE && duration > 600) ||
          info.state == ServerState::DEAD) {
        it = chunk_server_info_.erase(it);
      } else {
        it++;
      }
    }
  }
  uint64_t now_sec = std::chrono::duration_cast<std::chrono::seconds>(
                         time_provider_().time_since_epoch())
                         .count();

  std::vector<std::string> new_orphans =
      namespace_manager_.SweepTrash(now_sec, trash_ttl_seconds_);

  if (!new_orphans.empty()) {
    chunk_manager_.DecrementRefCount(new_orphans);
  }

  timer_queue_.WakeUpExpired(time_provider_());
}

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext* context,
                                     const ::mini_fs::HeartbeatRequest* request,
                                     ::mini_fs::HeartbeatReply* response) {
  std::string chunk_server_ip = request->chunkserver_id();
  LOG_INFO("Get chunk server :" << chunk_server_ip);
  // the request comes from the chunk server
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    chunk_server_info_[chunk_server_ip].last_heartbeat = time_provider_();
    chunk_server_info_[chunk_server_ip].state = ServerState::ALIVE;
    chunk_server_info_[chunk_server_ip].total_space = request->total_space();
    chunk_server_info_[chunk_server_ip].used_space = request->used_space();
  }

  LOG_INFO("Received heartbeat from " << chunk_server_ip);

  for (const auto& target_chunk_handle : chunk_manager_.PopOrphanChunks(
           mini_fs::constants::master::MAX_PIGGYBACK_SIZE)) {
    response->add_orphan_chunks(target_chunk_handle);
  }

  // lease extension
  for (auto chunk_handle : request->request_lease_extensions()) {
    std::optional<LeaseInfo> lease_info = chunk_manager_.GetLease(chunk_handle);
    if (!lease_info.has_value()) {
      continue;
    }

    if (chunk_manager_.IsSnapshotPending(chunk_handle)) {
      LOG_INFO("Intercepted lease extension for SnapshotPending chunk: "
               << chunk_handle);
      continue;
    }

    // only master can request lease extension
    if (lease_info.value().primary != request->chunkserver_id()) {
      continue;
    }

    LeaseInfo updated_lease = lease_info.value();
    lease_info.value().expiration_time =
        time_provider_() + std::chrono::seconds(lease_ttl_seconds_);

    chunk_manager_.UpdateLease(chunk_handle, lease_info.value());
    response->add_granted_lease_extensions(chunk_handle);
  }

  response->set_success(true);

  return ::grpc::Status::OK;
}

::grpc::Status Master::CreateFile(grpc::ServerContext* context,
                                  const ::mini_fs::CreateFileRequest* request,
                                  ::mini_fs::CreateFileReply* response) {
  std::string file_name = request->filename();

  // 1. create a node in namespace tree.
  MetadataNode* newNode =
      namespace_manager_.CreateNode(file_name, NodeType::FILE);
  if (!newNode) {
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::ALREADY_EXISTS,
                          "File already exists");
  }

  // write to WAL
  {
    mini_fs::WALRecord record;
    record.set_action(mini_fs::WALRecord::ACTION_CREATE_FILE);
    record.set_file_name(file_name);
    record.set_timestamp(static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            time_provider_().time_since_epoch())
            .count()));
    if (!wal_manager_->AppendLog(record)) {
      return ::grpc::Status(grpc::StatusCode::INTERNAL, "The disk is full");
    }
  }

  // setup response
  response->set_success(true);
  LOG_INFO("[Master] The flie "
           << file_name << " has been successfully created in namespace.");

  return ::grpc::Status::OK;
}

::grpc::Status Master::AllocateChunk(
    grpc::ServerContext* context, const mini_fs::AllocateChunkRequest* request,
    mini_fs::AllocateChunkReply* reply) {
  std::string file_name = request->filename();
  int32_t chunk_index = request->chunk_index();

  MetadataNode* node = namespace_manager_.FindNode(file_name);
  if (!node) {
    reply->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND, "File not found");
  }

  // 2. check if the input chunk_index is valid
  if (chunk_index < node->chunk_handles.size()) {
    // 🌟 冪等重試 (Idempotent Retry)：Client 之前可能遇到了
    // Timeout，直接回傳既有配發結果
    std::string existing_handle = node->chunk_handles[chunk_index];
    std::vector<std::string> existing_replicas =
        chunk_manager_.GetReplicas(existing_handle).value();

    // 防呆：如果 Metadata 有紀錄 handle 卻沒有 Replica 列表，代表內部狀態異常
    if (existing_replicas.empty()) {
      LOG_ERROR("[Master] Metadata corruption: No replicas found for chunk "
                << existing_handle);
      reply->set_success(false);
      return ::grpc::Status(::grpc::StatusCode::INTERNAL,
                            "Metadata corruption");
    }

    reply->set_success(true);
    reply->set_chunk_handle(existing_handle);
    reply->set_primary_location(
        existing_replicas[0]);  // 依照我們當初配發的邏輯，第一台即為預設
                                // Primary

    for (size_t i = 1; i < existing_replicas.size(); ++i) {
      reply->add_secondary_locations(existing_replicas[i]);
    }

    LOG_INFO("[Master] Idempotent retry: Returned already allocated chunk "
             << existing_handle << " for file " << file_name << " at index "
             << chunk_index);
    return ::grpc::Status::OK;
  } else if (chunk_index > node->chunk_handles.size()) {
    // 不允許跳號配發 Chunk (例如 0 還沒配發就要求配發 1)
    reply->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::OUT_OF_RANGE,
                          "Chunk index out of sequence");
  }

  std::vector<std::string> alive_servers;
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    for (auto& [chunk_server_ip, serverInfo] : chunk_server_info_) {
      if (serverInfo.state == ServerState::ALIVE)
        alive_servers.push_back(chunk_server_ip);
    }
  }

  if (alive_servers.size() < 3) {
    LOG_WARN("[Master] Warning: The available ChunkServer is not enough ("
             << alive_servers.size() << "/3)");
    reply->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                          "Not enough chunkservers");
  }

  // 簡化實作：取前三台 (實務上可以做 Random Shuffle 避免集中負載)
  std::vector<std::string> chosen_servers(alive_servers.begin(),
                                          alive_servers.begin() + 3);

  // 4. 產生全域唯一的 Chunk Handle
  std::string handle_str = chunk_manager_.AllocateNewChunk(chosen_servers);

  // 5. 寫入 WAL (我們暫時沿用 ACTION_CREATE_FILE 作為附加上去的操作)
  {
    mini_fs::WALRecord record;
    // 💡 未來建議在 WALRecord proto 裡面新增 ACTION_ALLOCATE_CHUNK 來區分
    record.set_action(mini_fs::WALRecord::ACTION_CREATE_FILE);
    record.set_file_name(file_name);
    record.set_chunk_handle(handle_str);
    for (const auto& loc : chosen_servers) {
      record.add_replica_locations(loc);
    }
    record.set_timestamp(static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            time_provider_().time_since_epoch())
            .count()));
    if (!wal_manager_->AppendLog(record)) {
      return ::grpc::Status(grpc::StatusCode::INTERNAL, "The disk is full");
    }
  }

  // 6. 更新 Master 記憶體中的 Metadata
  node->chunk_handles.push_back(handle_str);

  // 7. 回傳結果，明確指定 Primary 與 Secondary
  reply->set_success(true);
  reply->set_chunk_handle(handle_str);
  reply->set_primary_location(chosen_servers[0]);  // 指定第一台為 Primary
  for (size_t i = 1; i < chosen_servers.size(); ++i) {
    reply->add_secondary_locations(chosen_servers[i]);
  }

  LOG_INFO("[Master] Allocated chunk " << handle_str << " for file "
                                       << file_name);
  return ::grpc::Status::OK;
}

::grpc::Status Master::DeleteFile(grpc::ServerContext* context,
                                  const mini_fs::DeleteFileRequest* request,
                                  mini_fs::DeleteFileReply* response) {
  std::string file_name = request->filename();
  if (file_name.empty()) {
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "File name cannot be empty");
  }

  // 取得當前的時間戳記
  uint64_t current_timestamp = std::chrono::duration_cast<std::chrono::seconds>(
                                   time_provider_().time_since_epoch())
                                   .count();

  // 呼叫 NamespaceManager 進行就地改名與隱藏
  bool success = namespace_manager_.DeleteNode(file_name, current_timestamp);

  if (success) {
    LOG_INFO(
        "[Master] Successfully initiated lazy deletion for: " << file_name);
  } else {
    LOG_ERROR("[Master] Failed to delete file (not found or is a directory): "
              << file_name);
  }

  response->set_success(success);
  return ::grpc::Status::OK;
}

::grpc::Status Master::GetChunkLocation(
    ::grpc::ServerContext* context,
    const ::mini_fs::GetChunkLocationRequest* request,
    ::mini_fs::GetChunkLocationReply* response) {
  std::string chunk_handle;
  std::string chosen_primary;
  std::vector<std::string> secondaries;
  bool needs_new_lease = false;
  {
    /*
    The giant lock is expedient solution where performance is not considered.
    At phase 1, to ensure consistency between chunk_leases_ and
    chunk_server_info_, the unique lock is adopted. Neverthelss, it will become
    bottleneck in the scenario of high-concurrency.
    In the following step, we will enhance management of lock on metadata and
    lease, try to downgrade the file search process to `shared_lock`.
    */
    std::unique_lock<std::shared_mutex> lock(mtx_);
    std::string file_name = request->filename();
    MetadataNode* node = namespace_manager_.FindNode(file_name);
    if (!node) {
      return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                            "The file does not exist");
    }

    if (request->chunk_index() >= node->chunk_handles.size()) {
      return ::grpc::Status(::grpc::StatusCode::OUT_OF_RANGE,
                            "The chunk index is out of range");
    }
    chunk_handle = node->chunk_handles[request->chunk_index()];
    if (chunk_manager_.IsSnapshotPending(chunk_handle)) {
      LOG_INFO("[Master] Intercepted write intent for SnapshotPending chunk: "
               << chunk_handle);

      auto future = cow_coordinator_->WaitForClone(
          file_name, request->chunk_index(), chunk_handle);
      lock.unlock();
      std::string new_chunk_handle = future.get();
      lock.lock();

      if (new_chunk_handle.empty()) {
        return ::grpc::Status(::grpc::StatusCode::INTERNAL,
                              "CoW Clone process failed");
      }

      node = namespace_manager_.FindNode(file_name);
      if (!node || request->chunk_index() >= node->chunk_handles.size()) {
        return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                              "File or chunk no longer exists");
      }

      // Double-Check：只有第一個醒來、且發現節點仍指向舊 handle
      // 的執行緒負責更新狀態
      if (node->chunk_handles[request->chunk_index()] == chunk_handle) {
        std::optional<std::vector<std::string>> replicas_opt =
            chunk_manager_.GetReplicas(new_chunk_handle);

        if (!replicas_opt.has_value()) {
          return ::grpc::Status(::grpc::StatusCode::INTERNAL, "No replicas");
        }

        mini_fs::WALRecord record;
        record.set_action(mini_fs::WALRecord::ACTION_UPDATE_CHUNK_HANDLE);
        record.set_file_name(file_name);
        record.set_chunk_index(request->chunk_index());
        record.set_chunk_handle(new_chunk_handle);
        for (size_t i = 0; i < replicas_opt.value().size(); ++i)
          record.add_replica_locations(replicas_opt.value().at(i));
        record.set_timestamp(mini_fs::utils::GetCurrentEpochSeconds());

        if (!wal_manager_->AppendLog(record)) {
          return ::grpc::Status(::grpc::StatusCode::INTERNAL,
                                "record writing is not successful");
        }

        namespace_manager_.UpdateChunkHandle(file_name, request->chunk_index(),
                                             new_chunk_handle);
        chunk_manager_.DecrementRefCount({chunk_handle});
      }
      chunk_handle = node->chunk_handles[request->chunk_index()];
    }

    response->set_chunk_handle(chunk_handle);

    const auto& lease_info = chunk_manager_.GetLease(chunk_handle);
    if (lease_info.has_value() &&
        time_provider_() <= lease_info.value().expiration_time) {
      response->set_chunk_handle(chunk_handle);
      response->set_primary_location(lease_info.value().primary);
      for (const auto& sec : lease_info.value().secondaries) {
        response->add_secondary_locations(sec);
      }
      response->set_success(true);
      return ::grpc::Status::OK;
    }

    std::vector<std::string> alive_servers;
    // the chunk_replicas = the address of chunk servers holding the replica of
    // servers
    const auto& chunk_replicas = chunk_manager_.GetReplicas(chunk_handle);
    if (chunk_replicas.has_value()) {
      for (const std::string& chunk_server_ip : chunk_replicas.value()) {
        if (chunk_server_info_.count(chunk_server_ip) &&
            chunk_server_info_[chunk_server_ip].state == ServerState::ALIVE) {
          alive_servers.push_back(chunk_server_ip);
        }
      }
    }

    if (alive_servers.empty()) {
      return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                            "There is no server alive");
    }

    size_t chosen_idx = 0;
    {
      std::random_device rd;
      std::mt19937 gen(rd());
      std::uniform_int_distribution<size_t> dist(0, alive_servers.size() - 1);
      chosen_idx = dist(gen);
    }

    chosen_primary = alive_servers[chosen_idx];
    alive_servers.erase(alive_servers.begin() + chosen_idx);
    secondaries = std::move(alive_servers);
    needs_new_lease = true;

  }  // unlock

  if (needs_new_lease) {
    LOG_INFO("Assigning new primary for " << chunk_handle << " to "
                                          << chosen_primary);

    // 呼叫輔助函數，建立 stub 並發送 GrantLease RPC
    bool grant_success =
        SendGrantLeaseRPC(chosen_primary, chunk_handle, lease_ttl_seconds_);

    if (!grant_success) {
      // 如果這台突然連不上，我們應該回傳錯誤，讓 Client 稍後重試
      return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                            "Failed to grant lease to primary");
    }

    // ==========================================
    // 階段 3：重新上鎖，寫入成功狀態
    // ==========================================
    chunk_manager_.UpdateLease(
        chunk_handle,
        LeaseInfo{.primary = chosen_primary,
                  .secondaries = secondaries,
                  .expiration_time = time_provider_() +
                                     std::chrono::seconds(lease_ttl_seconds_)});

    // 填寫 response 準備回傳給 Client
    response->set_chunk_handle(chunk_handle);
    response->set_primary_location(chosen_primary);
    for (const auto& sec : secondaries) {
      response->add_secondary_locations(sec);
    }
  }

  response->set_success(true);

  return ::grpc::Status::OK;
}

std::vector<std::string> Master::GetAliveServers(
    const std::string& chunk_handle) {
  std::vector<std::string> alive_servers;
  const auto& chunk_replicas = chunk_manager_.GetReplicas(chunk_handle);
  if (chunk_replicas.has_value()) {
    for (const std::string& location : chunk_replicas.value()) {
      if (chunk_server_info_[location].state == ServerState::ALIVE) {
        alive_servers.push_back(location);
      }
    }
  }

  return alive_servers;
}

// 在 master.cpp 裡面
bool Master::SendGrantLeaseRPC(const std::string& target_ip,
                               const std::string& chunk_handle,
                               int lease_duration_seconds) {
  mini_fs::GrantLeaseRequest request;
  request.set_chunk_handle(chunk_handle);
  request.set_lease_duration_seconds(lease_duration_seconds);

  mini_fs::GrantLeaseReply reply;
  grpc::ClientContext context;

  // 業務邏輯歸 Master 管：設定 2 秒 Timeout
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(2));

  // 透過乾淨的介面呼叫
  grpc::Status status =
      cs_comm_->GrantLease(&context, target_ip, request, &reply);

  if (!status.ok()) {
    LOG_ERROR("GrantLease RPC to "
              << target_ip << " failed. Error: " << status.error_message());
    return false;
  }

  if (!reply.success()) {
    LOG_ERROR("ChunkServer " << target_ip << " rejected GrantLease.");
    return false;
  }

  return true;
}

::grpc::Status Master::CreateSnapshot(::grpc::ServerContext* context,
                                      const ::mini_fs::SnapshotRequest* request,
                                      ::mini_fs::SnapshotResponse* response) {
  std::string src = request->source_path();
  std::string target = request->target_path();
  // collected chunk handles
  std::vector<std::string> copied_chunks;

  bool success = namespace_manager_.CreateSnapshot(src, target, copied_chunks);
  if (!success) {
    response->set_success(false);
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        "Snapshot failed: Source not found, or Target invalid");
  }

  if (!copied_chunks.empty()) {
    chunk_manager_.IncrementRefCount(copied_chunks);
    chunk_manager_.MarkSnapshotPending(copied_chunks);
  }

  // 3. write to WAL for persistence
  mini_fs::WALRecord record;
  record.set_action(mini_fs::WALRecord::ACTION_CREATE_SNAPSHOT);
  record.set_file_name(src);
  record.set_target_path(target);
  record.set_timestamp(mini_fs::utils::GetCurrentEpochSeconds());

  if (!wal_manager_->AppendLog(record)) {
    return ::grpc::Status(grpc::StatusCode::INTERNAL, "The disk is full");
  }

  response->set_success(true);
  LOG_INFO("[Master] Snapshot created successfully from " << src << " to "
                                                          << target);
  return ::grpc::Status::OK;
}

::grpc::Status Master::ReportCloneComplete(
    ::grpc::ServerContext* context,
    const ::mini_fs::ReportCloneCompleteRequest* request,
    ::mini_fs::ReportCloneCompleteReply* response) {
  LOG_INFO("[Master] Received ReportCloneComplete from "
           << request->chunkserver_id() << " for chunk "
           << request->new_chunk_handle()
           << ", success=" << request->success());

  cow_coordinator_->OnReportCloneComplete(request->new_chunk_handle(),
                                          request->chunkserver_id(),
                                          request->success());
  response->set_success(true);
  return ::grpc::Status::OK;
}

std::optional<LeaseInfo> Master::GetLeaseState(
    const std::string& chunk_handle) {
  return chunk_manager_.GetLease(chunk_handle);
}

}  // namespace mini_fs