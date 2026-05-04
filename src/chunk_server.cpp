#include "chunk_server.h"

#include <filesystem>
#include <thread>

#include "logger.h"

mini_fs::ChunkServer::ChunkServer(
    std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
    const std::string& server_address, std::shared_ptr<IFileSystem> fs)
    : master_comm_(std::move(master_comm)),
      server_address_(server_address),
      fs_(fs) {
  LOG_INFO("[ChunkServer] Init the chunk server " << server_address_);
}

bool mini_fs::ChunkServer::SendHeartbeatOnce() {
  ::grpc::ClientContext context;
  mini_fs::HeartbeatRequest req;
  req.set_chunkserver_id(server_address_);

  mini_fs::HeartbeatReply rep;
  ::grpc::Status status = master_comm_->SendHeartbeat(&context, req, &rep);
  if (!status.ok()) {
    LOG_INFO("fail to connect to the master! Retrying in 5s...");
    return false;
  }
  return rep.success();
}

void mini_fs::ChunkServer::Start() {
  LOG_INFO("[ChunkServer] the server " << server_address_
                                       << " run start to send heartbeat msg!");
  while (is_running_) {
    SendHeartbeatOnce();
    std::this_thread::sleep_for(std::chrono::seconds(5));
  }
}

::grpc::Status mini_fs::ChunkServer::WriteChunk(
    ::grpc::ServerContext* context, const ::mini_fs::WriteChunkRequest* request,
    ::mini_fs::WriteChunkReply* response) {
  // Compose file path
  std::string file_path = "/tmp/gfs_chunks/" + request->chunk_handle();

  // Call file system interface to write data
  bool success = fs_->WriteFile(file_path, request->offset(), request->data());

  response->set_success(success);
  if (success) {
    response->set_bytes_written(request->data().size());
  }
  return ::grpc::Status::OK;
}

::grpc::Status mini_fs::ChunkServer::ReadChunk(
    ::grpc::ServerContext* context, const ::mini_fs::ReadChunkRequest* request,
    ::mini_fs::ReadChunkReply* response) {
  std::string file_path = "/tmp/gfs_chunks/" + request->chunk_handle();
  std::string out_data;
  bool success = fs_->ReadChunkData(request->chunk_handle(), request->offset(),
                                    request->length(), out_data);

  response->set_success(success);
  if (success) {
    response->set_data(out_data);
  }

  return ::grpc::Status::OK;
}