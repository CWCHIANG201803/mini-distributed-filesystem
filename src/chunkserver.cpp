#include "chunkserver.h"

#include <thread>

#include "utils/constants.h"
#include "utils/logger.h"
using namespace mini_fs;

ChunkServer::ChunkServer(
    std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
    const std::string& serverAddress, std::shared_ptr<IFileSystem> fs)
    : master_comm_(std::move(master_comm)),
      serverAddress_(serverAddress),
      fs_(fs) {
  LOG_INFO("[ChunkServer] Init the chunk server " << serverAddress_);
}

bool ChunkServer::SendHeartbeatOnce() {
  ::grpc::ClientContext context;
  mini_fs::HeartbeatRequest req;
  req.set_chunkserver_id(serverAddress_);

  mini_fs::HeartbeatReply rep;
  ::grpc::Status status = master_comm_->SendHeartbeat(&context, req, &rep);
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
  auto staged_data_opt = stag_buffer_.Get(request->data_id());
  if (!staged_data_opt.has_value()) {
    LOG_ERROR("[ChunkServer] Data ID not found in staging buffer: "
              << request->data_id());
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Staged data not found or expired");
  }

  std::string chunk_handle = request->chunk_handle();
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

::grpc::Status mini_fs::ChunkServer::PushData(
    ::grpc::ServerContext* context, const ::mini_fs::PushDataRequest* request,
    ::mini_fs::PushDataReply* response) {
  if (request->chunk_handle().empty() || request->data_id().empty()) {
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "The request input is incomplete");
  }

  // To defend very large data!
  if (request->data().size() > kChunkSize) {
    LOG_ERROR("[ChunkServer] Client tried to push oversized data: "
              << request->data().size() << " bytes.");
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::OUT_OF_RANGE,
                          "Data size exceeds maximum allowed size.");
  }
  // the data structure itself has unique lock, there is no need to lock again.
  stag_buffer_.Put(request->data_id(), request->data());

  // keep track of data stream
  LOG_INFO("[ChunkServer] Successfully staged data. [ID: "
           << request->data_id() << "] [Chunk: " << request->chunk_handle()
           << "] [Size: " << request->data().size() << " bytes]");
  response->set_bytes_written(request->data().size());
  response->set_success(true);
  return ::grpc::Status::OK;
}