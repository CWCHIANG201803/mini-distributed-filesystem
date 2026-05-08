#include "chunk_server.h"

#include <filesystem>
#include <thread>

#include "common/constants.h"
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
  // 1. 🛡️ 防禦性檢查：先確認提貨單號 (data_id) 真的有貨
  auto staged_data_opt = stag_buffer_.Get(request->data_id());
  if (!staged_data_opt.has_value()) {
    LOG_ERROR("Data ID not found in staging buffer: " << request->data_id());
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Staged data not found or expired");
  }

  // 2. 組裝路徑
  std::string file_path = "/tmp/gfs_chunks/" + request->chunk_handle();

  // 3. 寫入檔案 (這時用 .value() 絕對安全)
  bool success =
      fs_->WriteFile(file_path, request->offset(), staged_data_opt.value());

  response->set_success(success);
  if (success) {
    response->set_bytes_written(staged_data_opt.value().size());
    // 🌟 寫入成功後，別忘了把暫存區清掉！
    stag_buffer_.Remove(request->data_id());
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

  if (out_data.empty()) {
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Result is empty. Not found");
  }

  response->set_success(success);
  if (success) {
    response->set_data(out_data);
  }

  return ::grpc::Status::OK;
}

// incomplete!
::grpc::Status mini_fs::ChunkServer::PushData(
    ::grpc::ServerContext* context, const ::mini_fs::PushDataRequest* request,
    ::mini_fs::PushDataReply* response) {
  if (request->chunk_handle().empty() || request->data_id().empty()) {
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "The request is incomplete");
  }

  // To defend very large data!
  if (request->data().size() > kChunkSize) {
    LOG_ERROR("Client tried to push oversized data: " << request->data().size()
                                                      << " bytes.");
    response->set_success(false);
    return ::grpc::Status(::grpc::StatusCode::OUT_OF_RANGE,
                          "Data size exceeds maximum allowed size.");
  }
  // the data structure itself has unique lock, there is no need to lock again.
  stag_buffer_.Put(request->data_id(), request->data());

  // keep track of data stream
  LOG_INFO("Successfully staged data. [ID: "
           << request->data_id() << "] [Chunk: " << request->chunk_handle()
           << "] [Size: " << request->data().size() << " bytes]");

  response->set_success(true);
  return ::grpc::Status::OK;
}