#include "client.h"

#include <thread>

#include "logger.h"

Client::Client(std::unique_ptr<ClientMasterCommunicator> comm,
               const std::string& client_address, int retry_delay_ms)
    : comm_(std::move(comm)),
      // stub_(gfs::MasterService::NewStub(channel)),
      client_address_(client_address),
      retry_delay_ms_(retry_delay_ms) {
  LOG_INFO("[Client] Init the client " << client_address_);
}

bool Client::CreateFile(const std::string& file_name) {
  int retries = 5;
  while (retries >= 0) {
    ::grpc::ClientContext context;
    gfs::CreateFileRequest req;
    req.set_filename(file_name);

    gfs::CreateFileReply rep;
    ::grpc::Status status = comm_->CreateFile(&context, req, &rep);

    // 1. First check if "network/RPC communication" succeeded.
    if (!status.ok()) {
      LOG_ERROR("[Client] RPC network communication failed! Error code: "
                << status.error_code() << ", msg: " << status.error_message());
    }
    // 2. If communication succeeded, then check if Master's "business logic"
    //    provided enough resources.
    else if (!rep.success() || rep.chunk_handle().empty() ||
             rep.replica_locations_size() == 0) {
      LOG_INFO("[Client] Master Reply: The chunk server is not enough, wait..");
    }
    // 3. Communication succeeded, and Master successfully allocated machines.
    else {
      LOG_INFO("[Client] The file has been created successfully");
      LOG_INFO("The chunk handle is " << rep.chunk_handle());
      LOG_INFO("The replica IP list:");
      std::vector<std::string> replica_locations;
      for (int idx = 0; idx < rep.replica_locations_size(); ++idx) {
        LOG_INFO("idx = " << idx << " " << rep.replica_locations(idx));
        replica_locations.push_back(rep.replica_locations(idx));
      }
      chunk_handle_replica_map_[file_name] =
          std::make_pair(rep.chunk_handle(), replica_locations);
      return true;
    }

    retries--;
    std::this_thread::sleep_for(std::chrono::seconds(retry_delay_ms_));
  }
  return false;
}

bool Client::WriteChunk(const std::string& chunk_handle,
                        const std::string& chunkserver_ip, int offset,
                        const std::string& data) {
  auto channel =
      grpc::CreateChannel(chunkserver_ip, grpc::InsecureChannelCredentials());
  auto chunk_stub = gfs::ChunkServerService::NewStub(channel);

  ::grpc::ClientContext context;
  gfs::WriteChunkRequest req;
  gfs::WriteChunkReply rep;

  req.set_chunk_handle(chunk_handle);
  req.set_offset(offset);
  req.set_data(data);

  ::grpc::Status status = chunk_stub->WriteChunk(&context, req, &rep);

  if (!status.ok()) {
    LOG_ERROR("[Client] RPC network communication failed! Error code: "
              << status.error_code() << ", msg: " << status.error_message());
    return false;
  }

  if (!rep.success()) {
    LOG_ERROR("[Client] chunk server refuses writing data");
    return false;
  }

  LOG_INFO("[Client]Writing chunk is successful. The written bytes: "
           << rep.bytes_written());
  return true;
}

bool Client::GetChunkLocationFromMaster(
    const std::string& filename, int32_t chunk_index,
    std::string& out_chunk_handle, std::vector<std::string>& out_replica_ips) {
  // The client will do grpc to get data from the master

  ::grpc::ClientContext context;
  gfs::GetChunkLocationRequest req;
  req.set_filename(filename);
  req.set_chunk_index(chunk_index);
  gfs::GetChunkLocationReply rep;

  ::grpc::Status status = comm_->GetChunkLocation(&context, req, &rep);
  if (!status.ok()) {
    LOG_ERROR("[Client] Unable to get correct result. Error code: "
              << status.error_code() << ", msg: " << status.error_message());
    return false;
  }
  out_chunk_handle = rep.chunk_handle();
  LOG_INFO("[Client] Success. The file name "
           << filename << " the chunk handle " << out_chunk_handle);
  LOG_INFO("[Client] The replica locations : ");
  for (int idx = 0; idx < rep.replica_locations_size(); idx++) {
    out_replica_ips.push_back(rep.replica_locations(idx));
    LOG_INFO(out_replica_ips[idx]);
  }

  return true;
}

bool Client::FetchDataFromChunkServer(const std::string& chunkserver_ip,
                                      const std::string& handle, int offset,
                                      int length, std::string& out_data) {
  auto channel =
      grpc::CreateChannel(chunkserver_ip, grpc::InsecureChannelCredentials());
  auto chunk_stub = gfs::ChunkServerService::NewStub(channel);

  ::grpc::ClientContext context;
  gfs::ReadChunkRequest req;
  req.set_chunk_handle(handle);
  req.set_offset(offset);
  req.set_length(length);

  gfs::ReadChunkReply rep;

  ::grpc::Status status = chunk_stub->ReadChunk(&context, req, &rep);
  if (!status.ok()) {
    LOG_ERROR("[Client] Unable to get correct result. Error code: "
              << status.error_code() << ", msg: " << status.error_message());
    return false;
  }
  out_data = rep.data();
  LOG_INFO("[Client] Successfully read data \n" << out_data);

  return true;
}