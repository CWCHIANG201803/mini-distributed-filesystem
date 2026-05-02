#include "chunk_server.h"

#include <filesystem>
#include <thread>

#include "logger.h"

ChunkServer::ChunkServer(std::unique_ptr<MasterCommunicator> master_comm,
                         const std::string& server_address,
                         std::shared_ptr<IFileSystem> fs)
    : master_comm_(std::move(master_comm)),
      server_address_(server_address),
      fs_(fs) {
  LOG_INFO("[ChunkServer] Init the chunk server " << server_address_);
}

bool ChunkServer::SendHeartbeatOnce() {
  ::grpc::ClientContext context;
  gfs::HeartbeatRequest req;
  req.set_chunkserver_id(server_address_);

  gfs::HeartbeatReply rep;
  ::grpc::Status status = master_comm_->SendHeartbeat(&context, req, &rep);
  if (!status.ok()) {
    LOG_INFO("fail to connect to the master! Retrying in 5s...");
    return false;
  }
  return rep.success();
}

void ChunkServer::Start() {
  LOG_INFO("[ChunkServer] the server " << server_address_
                                       << " run start to send heartbeat msg!");
  while (is_running_) {
    SendHeartbeatOnce();
    std::this_thread::sleep_for(std::chrono::seconds(5));
  }
}

::grpc::Status ChunkServer::WriteChunk(::grpc::ServerContext* context,
                                       const ::gfs::WriteChunkRequest* request,
                                       ::gfs::WriteChunkReply* response) {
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

::grpc::Status ChunkServer::ReadChunk(::grpc::ServerContext* context,
                                      const ::gfs::ReadChunkRequest* request,
                                      ::gfs::ReadChunkReply* response) {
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