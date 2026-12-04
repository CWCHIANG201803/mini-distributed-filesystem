#include "client.h"

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <future>
#include <thread>

#include "utils/constants.h"
#include "utils/logger.h"
#include "utils/utils.h"

namespace mini_fs {
Client::Client(std::unique_ptr<ClientMasterCommunicator> master_comm,
               std::unique_ptr<ClientChunkServerCommunicator> cs_comm,
               const std::string& clientAddress, int retry_delay_ms)
    : master_comm_(std::move(master_comm)),
      cs_comm_(std::move(cs_comm)),
      clientAddress_(clientAddress),
      retry_delay_ms_(retry_delay_ms) {
  LOG_INFO("[Client] Init the client " << clientAddress_);
}

bool Client::CreateFile(const std::string& file_name) {
  int retries = 5;
  while (retries >= 0) {  // retry pattern
    ::grpc::ClientContext context;
    mini_fs::CreateFileRequest req;
    req.set_filename(file_name);

    mini_fs::CreateFileReply rep;
    // advantage: can know who offers the service!
    ::grpc::Status status = master_comm_->CreateFile(&context, req, &rep);

    // 1. First check if "network/RPC communication" succeeded
    if (!status.ok()) {
      LOG_ERROR("[Client] RPC network communication failed! Error code: "
                << status.error_code() << ", msg: " << status.error_message());

    }
    // 2. If communication succeeded, then check if Master's "business logic
    // provided enough resources
    else if (!rep.success()) {
      LOG_INFO("[Client] Master Reply: The chunk server is not enough, wait..");
    }
    // 3. Communication succeeded, and Master successfully allocated machines
    else {
      LOG_INFO("[Client] The file has been created successfully in namespace");
      return true;
    }

    retries--;
    std::this_thread::sleep_for(std::chrono::milliseconds(retry_delay_ms_));
  }
  return false;
}

bool Client::AllocateChunk(const std::string& filename, int32_t chunk_index,
                           std::string& out_chunk_handle,
                           std::string& primary_ip,
                           std::vector<std::string>& secondary_ips) {
  int retries = 5;
  while (retries >= 0) {
    ::grpc::ClientContext context;
    mini_fs::AllocateChunkRequest req;
    req.set_filename(filename);
    req.set_chunk_index(chunk_index);

    mini_fs::AllocateChunkReply rep;
    // ⚠️ 注意：你需要在 ClientMasterCommunicator 介面中新增這個 RPC 呼叫
    ::grpc::Status status = master_comm_->AllocateChunk(&context, req, &rep);

    if (!status.ok()) {
      LOG_ERROR("[Client] AllocateChunk RPC failed! Error code: "
                << status.error_code() << ", msg: " << status.error_message());
    } else if (!rep.success()) {
      LOG_INFO(
          "[Client] Master Reply: Failed to allocate chunk (possibly not "
          "enough chunkservers). Wait...");
    } else {
      out_chunk_handle = rep.chunk_handle();
      primary_ip = rep.primary_location();

      secondary_ips.clear();
      std::vector<std::string> all_replicas;
      all_replicas.push_back(primary_ip);

      for (int idx = 0; idx < rep.secondary_locations_size(); ++idx) {
        secondary_ips.push_back(rep.secondary_locations(idx));
        all_replicas.push_back(rep.secondary_locations(idx));
      }

      // 更新 Client 本地的快取 Map
      chunk_handle_replica_map_[filename] =
          std::make_pair(out_chunk_handle, all_replicas);

      LOG_INFO("[Client] Successfully allocated chunk: " << out_chunk_handle);
      LOG_INFO("[Client] Primary IP: " << primary_ip);
      return true;
    }

    retries--;
    std::this_thread::sleep_for(std::chrono::milliseconds(retry_delay_ms_));
  }
  return false;
}

bool Client::DeleteFile(const std::string& filename) {
  ::grpc::ClientContext context;
  mini_fs::DeleteFileRequest request;
  request.set_filename(filename);
  mini_fs::DeleteFileReply reply;

  grpc::Status status = master_comm_->DeleteFile(&context, request, &reply);
  if (!status.ok()) {
    LOG_ERROR(
        "[Client] Failed to delete file. Error: " << status.error_message());
    return false;
  }
  return reply.success();
}

bool Client::GetChunkLocationFromMaster(
    const std::string& filename, int32_t chunk_index,
    std::string& out_chunk_handle, std::string& primary_ip,
    std::vector<std::string>& secondary_ips) {
  // we will send a request to the master service `GetChunkLocation`

  secondary_ips.clear();
  primary_ip.clear();
  out_chunk_handle.clear();

  // package input data to request
  // need to check if input data is valid
  mini_fs::GetChunkLocationRequest req;
  req.set_filename(filename);
  req.set_chunk_index(chunk_index);
  ::grpc::ClientContext context;

  // prepare a container for response
  mini_fs::GetChunkLocationReply rep;

  // Do remote process call of the service GetChunkLocation
  ::grpc::Status status = master_comm_->GetChunkLocation(&context, req, &rep);
  // confirm if the remote process call is successful
  if (!status.ok()) {
    LOG_ERROR("[Client] Unable to get correct result. Error code: "
              << status.error_code() << ", msg: " << status.error_message());
    return false;
  }

  out_chunk_handle = rep.chunk_handle();
  primary_ip = rep.primary_location();
  // check if response is as expected and do subsequent action
  LOG_INFO("[Client] Success. The file name "
           << filename << " the chunk handle " << out_chunk_handle);
  LOG_INFO("[Client] The replica locations : ");
  LOG_INFO("[Client] Primary : " << primary_ip);
  std::stringstream ss;
  ss << "[Client] Secondary : ";
  for (int idx = 0; idx < rep.secondary_locations_size(); idx++) {
    secondary_ips.push_back(rep.secondary_locations(idx));
    ss << secondary_ips[idx];
    ss << " ";
  }
  LOG_INFO(ss.str());

  return true;
}

bool Client::FetchDataFromChunkServer(const std::string& chunkserver_ip,
                                      const std::string& handle, int offset,
                                      int length, std::string& out_data) {
  ::grpc::ClientContext context;
  mini_fs::ReadChunkRequest req;
  req.set_chunk_handle(handle);
  req.set_offset(offset);
  req.set_length(length);

  mini_fs::ReadChunkReply rep;
  ::grpc::Status status =
      cs_comm_->ReadChunk(chunkserver_ip, &context, req, &rep);
  if (!status.ok()) {
    LOG_ERROR("[Client] Unable to get correct result. Error code: "
              << status.error_code() << ", msg: " << status.error_message());
    return false;
  }
  out_data = rep.data();
  LOG_INFO("[Client] Successfully read data \n" << out_data);
  return true;
}

bool Client::InternalPushData(
    const std::string& ip, const std::string& chunk_handle,
    const std::string& data_id, const std::string& data,
    const std::vector<std::string>& downstream_replicas) {  // 👈 接收名單

  auto stream = cs_comm_->OpenPushDataStream(ip);
  if (!stream) {
    LOG_ERROR("[Client] Failed to open pipeline stream to " << ip);
    return false;
  }

  // 2. 設定每次切塊的大小 (Phase 1 先設定為 1MB = 1024 * 1024 bytes)
  const size_t kSliceSize = 1024 * 1024;
  size_t total_sent = 0;
  size_t data_size = data.size();

  LOG_INFO("[Client] Start streaming data to pipeline. Total size: "
           << data_size << " bytes");
  // 3. 開始源源不絕地切塊寫入
  // =========================================================================
  // Edge Case: Writing an empty file (data_size == 0)
  // We must enter the loop at least once even if there is no payload.
  // This ensures we send a "metadata-only" request (containing the data_id
  // and downstream_replicas) to establish the pipeline and initialize the
  // StagingBuffer on all chunkservers. Without this, the pipeline breaks,
  // and the subsequent WriteChunk command will fail due to missing data_id.
  // =========================================================================
  while (total_sent < data_size || data_size == 0) {
    size_t current_slice_size = std::min(kSliceSize, data_size - total_sent);

    mini_fs::PushDataRequest req;
    req.set_chunk_handle(chunk_handle);
    req.set_data_id(data_id);

    // 🔪 擷取 1MB 的小碎塊
    if (data_size > 0) {
      req.set_data(data.substr(total_sent, current_slice_size));
    }

    // 附上下游接力名單 (雖然每包都帶名單有點冗餘，但在目前的設計中最安全簡單)
    for (const std::string& next_ip : downstream_replicas) {
      req.add_downstream_replicas(next_ip);
    }

    // 把這 1MB 沖進水管！
    if (!stream->Write(req)) {
      LOG_ERROR("[Client] Pipeline broken during transmission at byte "
                << total_sent);
      return false;
    }

    total_sent += current_slice_size;

    // 處理 0 byte 檔案的邊界條件
    if (data_size == 0) break;
  }

  // 4. 關閉水管，並等待管線最後一站的回報
  grpc::Status status = stream->Finish();

  if (!status.ok()) {
    LOG_ERROR("[Client] Pipeline transmission failed! Error: "
              << status.error_message());
    return false;
  }

  LOG_INFO("[Client] Successfully streamed " << total_sent
                                             << " bytes through the pipeline!");
  return true;
}

bool Client::InternalSendWriteCommand(
    const std::string& primary_ip, const std::string& chunk_handle,
    const std::string& data_id, size_t offset_in_chunk,
    const std::vector<std::string>& secondary_ips) {
  ::grpc::ClientContext context;
  mini_fs::WriteChunkRequest req;

  // 1. 填寫輕量級指令
  req.set_chunk_handle(chunk_handle);
  req.set_data_id(data_id);
  req.set_offset(offset_in_chunk);

  // 2. 塞入小弟名單 (Protobuf 的 repeated string 寫法)
  for (const auto& ip : secondary_ips) {
    req.add_secondary_ips(ip);
  }

  // 3. 只對 Primary 發出致命一擊！
  mini_fs::WriteChunkReply rep;
  ::grpc::Status status = cs_comm_->WriteChunk(primary_ip, &context, req, &rep);

  if (!status.ok()) {
    LOG_ERROR("[Client] Control flow RPC failed: " << status.error_message());
    return false;
  }

  if (!rep.success()) {
    LOG_ERROR("[Client] Primary refused to write chunk");
    return false;
  }

  LOG_INFO("[Client] Successfully committed data! Bytes written: "
           << rep.bytes_written());
  return true;
}

::grpc::Status mini_fs::Client::WriteFile(const std::string& file_name,
                                          const std::string& data,
                                          size_t offset) {
  size_t chunk_index = offset / mini_fs::constants::chunkserver::kChunkSize;
  size_t offset_in_chunk = offset % mini_fs::constants::chunkserver::kChunkSize;

  if (offset_in_chunk + data.size() >
      mini_fs::constants::chunkserver::kChunkSize) {
    return ::grpc::Status(
        ::grpc::StatusCode::OUT_OF_RANGE,
        "Write spans across chunk boundaries (not supported yet)");
  }

  std::string chunk_handle;
  std::string primary_ip;
  std::vector<std::string> secondary_ips;
  if (!GetChunkLocationFromMaster(file_name, chunk_index, chunk_handle,
                                  primary_ip, secondary_ips)) {
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Failed to get chunk location from Master");
  }

  if (primary_ip.empty()) {
    return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                          "Master returned an empty primary IP");
  }

  // Data flow
  std::string data_id = mini_fs::utils::GenerateDataID();

  std::vector<std::string> all_replicas{primary_ip};
  all_replicas.insert(all_replicas.begin() + 1, secondary_ips.begin(),
                      secondary_ips.end());

  // 1. 決定第一站與下游名單
  // (Ticket 裡的 Network Distance Sorting 先以陣列順序作為基礎實作)
  std::string first_target = all_replicas[0];
  std::vector<std::string> downstream(all_replicas.begin() + 1,
                                      all_replicas.end());

  LOG_INFO("[Client] Initiating Linear Pipeline. Head Node: "
           << first_target << ", Pipeline length: " << all_replicas.size());

  // 2. Client 不再需要多執行緒廣播！只要對第一站發起一次呼叫即可！
  bool push_success =
      InternalPushData(first_target, chunk_handle, data_id, data, downstream);

  // 3. 檢查流水線是否全線貫通
  if (!push_success) {
    return ::grpc::Status(
        ::grpc::StatusCode::UNAVAILABLE,
        "Pipeline data push failed. A node in the chain might be dead.");
  }
  LOG_INFO("[Client] start InternalSendWriteCommand");
  // ==========================================
  // 🎮 Control Flow: Send Write Command
  // ==========================================
  if (!InternalSendWriteCommand(primary_ip, chunk_handle, data_id,
                                offset_in_chunk, secondary_ips)) {
    return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                          "Unable to send write command successfully");
  }

  return ::grpc::Status::OK;
}

::grpc::Status Client::ReadFile(const std::string& file_name, int offset,
                                int length, std::string& out_data) {
  size_t chunk_index =
      offset / mini_fs::constants::chunkserver::kChunkSize;  // to master
  size_t offset_in_chunk = offset % mini_fs::constants::chunkserver::kChunkSize;
  if (offset_in_chunk + length > mini_fs::constants::chunkserver::kChunkSize) {
    return ::grpc::Status(
        ::grpc::StatusCode::OUT_OF_RANGE,
        "Write spans across chunk boundaries (not supported yet)");
  }

  std::string chunk_handle;
  std::string primary_ip;
  std::vector<std::string> secondary_ips;
  if (!GetChunkLocationFromMaster(file_name, chunk_index, chunk_handle,
                                  primary_ip, secondary_ips)) {
    return ::grpc::Status(::grpc::StatusCode::NOT_FOUND,
                          "Failed to get chunk location from Master");
  }

  if (primary_ip.empty()) {
    return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE,
                          "Master returned an empty primary IP");
  }

  std::vector<std::string> all_replicas{primary_ip};
  all_replicas.insert(all_replicas.begin() + 1, secondary_ips.begin(),
                      secondary_ips.end());

  // try all locations and return as long as there is success
  // can we send request concurrently?
  for (const std::string ip : all_replicas) {
    if (FetchDataFromChunkServer(ip, chunk_handle, offset, length, out_data) &&
        !out_data.empty()) {
      return ::grpc::Status::OK;
    }
  }

  return ::grpc::Status(::grpc::StatusCode::NOT_FOUND, "Unable to read file");
}

::grpc::Status Client::Snapshot(const std::string& source_path,
                                const std::string& target_path) {
  if (source_path.empty() || target_path.empty()) {
    return ::grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT,
                          "Source and target paths cannot be empty");
  }

  ::grpc::ClientContext context;
  mini_fs::SnapshotRequest req;
  req.set_source_path(source_path);
  req.set_target_path(target_path);

  mini_fs::SnapshotResponse rep;
  ::grpc::Status status = master_comm_->CreateSnapshot(&context, req, &rep);

  if (!status.ok()) {
    LOG_ERROR("[Client] Snapshot RPC failed: " << status.error_message());
    return status;
  }

  if (!rep.success()) {
    LOG_ERROR("[Client] Master rejected snapshot from " << source_path << " to "
                                                        << target_path);
    return ::grpc::Status(::grpc::StatusCode::INTERNAL,
                          "Master rejected snapshot request");
  }
  return ::grpc::Status::OK;
}
}  // namespace mini_fs