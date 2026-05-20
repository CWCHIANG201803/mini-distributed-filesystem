#include "chunkserver.h"

#include <thread>

#include "utils/logger.h"
using namespace mini_fs;

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel,
                         const std::string& serverAddress,
                         std::shared_ptr<IFileSystem> fs)
    : stub_(mini_fs::MasterService::NewStub(channel)),
      serverAddress_(serverAddress),
      fs_(fs) {
  LOG_INFO("[ChunkServer] Init the chunk server " << serverAddress_);
}

bool ChunkServer::SendHeartbeatOnce() {
  ::grpc::ClientContext context;
  mini_fs::HeartbeatRequest req;
  req.set_chunkserver_id(serverAddress_);

  mini_fs::HeartbeatReply rep;
  ::grpc::Status status = stub_->SendHeartbeat(&context, req, &rep);
  if (!status.ok()) {
    LOG_INFO("[ChunkServer] Fail to connect to the master! Retrying in 5s...");
    return false;
  }
  return rep.success();
}

void ChunkServer::Start() {
  LOG_INFO("[ChunkServer] the server " << serverAddress_
                                       << " run start to send heartbeat msg!");
  while (is_running_) {
    SendHeartbeatOnce();
    std::this_thread::sleep_for(std::chrono::seconds(5));
  }
}

::grpc::Status ChunkServer::WriteChunk(
    ::grpc::ServerContext* context, const ::mini_fs::WriteChunkRequest* request,
    ::mini_fs::WriteChunkReply* response) {
  // 組合出檔案路徑
  std::string filepath = "/tmp/gfs_chunks/" + request->chunk_handle();

  // 呼叫介面，不用管底層怎麼實作！
  bool success = fs_->WriteFile(filepath, request->offset(), request->data());

  response->set_success(success);
  if (success) {
    response->set_bytes_written(request->data().size());
  }
  return ::grpc::Status::OK;
}