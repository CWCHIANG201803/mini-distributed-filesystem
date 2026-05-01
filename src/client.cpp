#include "client.h"

#include <thread>

#include "logger.h"

Client::Client(std::shared_ptr<grpc::Channel> channel,
               const std::string& client_address)
    : stub_(gfs::MasterService::NewStub(channel)),
      client_address_(client_address) {
  LOG_INFO("[Client] Init the client " << client_address_);
}

bool Client::CreateFile(const std::string& file_name) {
  int retries = 5;
  while (retries >= 0) {
    ::grpc::ClientContext context;
    gfs::CreateFileRequest req;
    req.set_filename(file_name);

    gfs::CreateFileReply rep;
    ::grpc::Status status = stub_->CreateFile(&context, req, &rep);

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
    std::this_thread::sleep_for(std::chrono::seconds(3));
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

  LOG_INFO("Writing chunk is successful. The written bytes: "
           << rep.bytes_written());
  return true;
}

bool Client::GetChunkLocationFromMaster(
    const std::string& filename, int32_t chunk_index,
    std::string& out_chunk_handle, std::vector<std::string>& out_replica_ips) {
  return false;
}

bool Client::FetchDataFromChunkServer(const std::string& ip,
                                      const std::string& handle,
                                      std::string& out_data) {
  return false;
}