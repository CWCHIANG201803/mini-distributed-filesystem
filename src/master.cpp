#include "master.h"

#include <thread>

#include "utils/logger.h"

using namespace mini_fs;

Master::Master(bool run_background_threads)
    : run_background_threads_(run_background_threads) {
  LOG_INFO("[Master] Init the master");
  root_ = std::make_unique<MetadataNode>();
  root_->type = NodeType::DIRECTORY;

  if (run_background_threads_) {
    sweeper_thread_ = std::thread(&Master::SweeperLoop, this);
    LOG_INFO("[Master] Background sweeper thread started.");
  }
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

      for (auto it = chunkServerInfo_.begin(); it != chunkServerInfo_.end();) {
        auto& info = it->second;
        auto duration =
            std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::steady_clock::now() - info.last_heartbeat)
                .count();

        // update server state to STALE if heartbeat msg is not sent more than
        // 10 secs
        if (info.state == ServerState::ALIVE && duration >= 10) {
          info.state = ServerState::STALE;
        }

        // remove server from the list if heartbeat msg is either not sent more
        // than 600 secs or flagged as dead
        if ((info.state == ServerState::STALE && duration > 600) ||
            info.state == ServerState::DEAD) {
          // delete the dead server and move to the next legal target
          it = chunkServerInfo_.erase(it);
        } else {
          it++;
        }
      }
    }
  }
}

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext* context,
                                     const ::mini_fs::HeartbeatRequest* request,
                                     ::mini_fs::HeartbeatReply* response) {
  LOG_INFO("Get chunk server :" << request->chunkserver_id());
  // the request comes from the chunk server
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    chunkServerInfo_[request->chunkserver_id()] =
        ChunkServerInfo{ServerState::ALIVE, std::chrono::steady_clock::now()};
  }

  response->set_success(true);

  return ::grpc::Status::OK;
}

::grpc::Status Master::CreateFile(grpc::ServerContext* context,
                                  const ::mini_fs::CreateFileRequest* request,
                                  ::mini_fs::CreateFileReply* response) {
  std::string file_name = request->filename();

  int32_t chunk_index = request->chunkindex();

  // TODO(Refactor): Resolve Semantic Overloading in CreateFile RPC
  //
  // Design Note:
  // Currently, this RPC merges "file creation" and "chunk allocation" into a
  // single operation. The 'chunk_index' field was initially intended for
  // appending subsequent chunks. However, to adhere to the Single
  // Responsibility Principle (SRP), we currently enforce a guard (chunk_index
  // == 0) to restrict this RPC purely to initial file creation.
  //
  // Future Plan:
  // In the upcoming refactoring phase, this overloaded RPC will be decoupled
  // into two distinct interfaces:
  // 1. CreateFile(filename): Solely responsible for creating the namespace
  // metadata node.
  // 2. AllocateChunk(filename, chunk_index): Dedicated to provisioning space on
  // ChunkServers.
  if (chunk_index != 0) {
    LOG_ERROR("[Master] CreateFile should start with chunk_index 0");
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "New file must start at chunk index 0");
  }

  MetadataNode* newNode =
      namespace_manager_.CreateNode(file_name, NodeType::FILE);
  if (!newNode) {
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::ALREADY_EXISTS,
                          "File already exists");
  }

  // Pick out servers alive
  std::vector<std::string> alive_servers;
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    for (auto& [id, serverInfo] : chunkServerInfo_) {
      if (serverInfo.state == ServerState::ALIVE) alive_servers.push_back(id);
    }
  }

  // confirm if the alive server is enough
  if (alive_servers.size() < 3) {
    LOG_WARN("[Master] Warning: The available ChunkServer is not enough ("
             << alive_servers.size() << "/3)");
    response->set_success(false);
    return ::grpc::Status::OK;
  }

  // generate the globally unique id for the chunk.
  uint64_t handle = nextChunkHandle_.fetch_add(1);
  std::string handle_str = "ch-" + std::to_string(handle);

  newNode->chunk_handles.push_back(handle_str);

  // setup response
  response->set_success(true);
  response->set_chunk_handle(handle_str);

  for (int idx = 0; idx < alive_servers.size(); ++idx) {
    response->add_replica_locations(alive_servers[idx]);
    chunk_handler_replica_map_[handle_str].push_back(alive_servers[idx]);
  }
  LOG_INFO("[Master] The flie "
           << file_name << " has been successfully created, allocated Chunk: "
           << handle_str);
  return ::grpc::Status::OK;
}

::grpc::Status Master::GetChunkLocation(
    ::grpc::ServerContext* context,
    const ::mini_fs::GetChunkLocationRequest* request,
    ::mini_fs::GetChunkLocationReply* response) {
  {
    std::unique_lock<std::shared_mutex> lock(mtx_);
    std::string file_name = request->filename();
    MetadataNode* node = namespace_manager_.FindNode(file_name);
    if (!node) {
      return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                            "The file does not exist");
    }

    if (request->chunk_index() >= node->chunk_handles.size()) {
      return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                            "The chunk index is not found");
    }
    std::string chunk_handle = node->chunk_handles[request->chunk_index()];
    response->set_chunk_handle(chunk_handle);
    if (chunk_handler_replica_map_.count(chunk_handle) > 0) {
      std::vector<std::string> replica_locations =
          chunk_handler_replica_map_[chunk_handle];
      for (int idx = 0; idx < replica_locations.size() - 1; idx++) {
        response->add_secondary_locations(replica_locations[idx]);
      }
      response->set_primary_location(
          chunk_handler_replica_map_[chunk_handle].back());
    }
  }

  return ::grpc::Status::OK;
}