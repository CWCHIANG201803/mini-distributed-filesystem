#include "master.h"

#include <thread>

#include "logger.h"

Master::Master() : sweeper_thread_(&Master::SweeperLoop, this) {
  // LOG_INFO("init the master" );
  root_ = std::make_unique<MetadataNode>();
  root_->type = NodeType::DIRECTORY;
}

Master::~Master() {
  is_running_ = false;
  if (sweeper_thread_.joinable()) {
    sweeper_thread_.join();
  }
}

void Master::SweeperLoop() {
  while (is_running_) {
    std::this_thread::sleep_for(std::chrono::seconds(2));
    {
      std::unique_lock<std::shared_mutex> lock(mtx_);

      for (auto it = chunk_server_info_.begin();
           it != chunk_server_info_.end();) {
        auto& info = it->second;
        auto duration =
            std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::steady_clock::now() - info.last_heartbeat)
                .count();

        // Update server state to STALE if heartbeat not received for 10+ secs.
        if (info.state == ServerState::ALIVE && duration >= 10) {
          info.state = ServerState::STALE;
        }

        // Remove server if heartbeat not received for 600+ secs or marked DEAD.
        if ((info.state == ServerState::STALE && duration > 600) ||
            info.state == ServerState::DEAD) {
          // Delete dead server and move to next.
          it = chunk_server_info_.erase(it);
        } else {
          it++;
        }
      }
    }
  }
}

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext* context,
                                     const ::gfs::HeartbeatRequest* request,
                                     ::gfs::HeartbeatReply* response) {
  std::unique_lock<std::shared_mutex> lock(mtx_);
  LOG_INFO("[Master] Received heartbeat from: " << request->chunkserver_id());

  auto it = chunk_server_info_.find(request->chunkserver_id());
  if (it == chunk_server_info_.end() || it->second.state != ServerState::DEAD) {
    chunk_server_info_[request->chunkserver_id()] =
        ChunkServerInfo{ServerState::ALIVE, std::chrono::steady_clock::now()};
  }

  response->set_success(true);
  return ::grpc::Status::OK;
}

::grpc::Status Master::CreateFile(grpc::ServerContext* context,
                                  const gfs::CreateFileRequest* request,
                                  gfs::CreateFileReply* response) {
  std::string file_name = request->filename();
  MetadataNode* new_node =
      namespace_manager_.CreateNode(file_name, NodeType::FILE);
  if (!new_node) {
    response->set_success(false);
    return ::grpc::Status::OK;
  }

  // Pick out alive servers.
  std::vector<std::string> alive_servers;
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    for (auto& [id, server_info] : chunk_server_info_) {
      if (server_info.state == ServerState::ALIVE) {
        alive_servers.push_back(id);
      }
    }
  }

  // Verify that enough alive servers are available.
  if (alive_servers.size() < 3) {
    LOG_INFO("[Master] Warning: The available ChunkServer is not enough ("
             << alive_servers.size() << "/3)");
    response->set_success(false);
    return ::grpc::Status::OK;
  }

  // Generate globally unique chunk ID.
  uint64_t handle = next_chunk_handle_.fetch_add(1);
  std::string handle_str = "ch-" + std::to_string(handle);

  new_node->chunk_handles.push_back(handle_str);

  // Setup response.
  response->set_success(true);
  response->set_chunk_handle(handle_str);

  for (int idx = 0; idx < alive_servers.size(); ++idx) {
    response->add_replica_locations(alive_servers[idx]);
  }
  LOG_INFO("[Master] File "
           << file_name
           << " successfully created, allocated chunk: " << handle_str);
  return ::grpc::Status::OK;
}

::grpc::Status Master::GetChunkLocation(
    ::grpc::ServerContext* context,
    const ::gfs::GetChunkLocationRequest* request,
    ::gfs::GetChunkLocationReply* response) {
  return ::grpc::Status::OK;
}