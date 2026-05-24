#include "client.h"

#include <thread>

#include "utils/logger.h"

using namespace mini_fs;

Client::Client(std::unique_ptr<ClientMasterCommunicator> master_comm,
               std::unique_ptr<ClientChunkServerCommunicator> cs_comm,
               const std::string& clientAddress, int retry_delay_ms)
    : master_comm_(std::move(master_comm)),
      cs_comm_(std::move(cs_comm)),
      clientAddress_(clientAddress),
      retry_delay_ms_(retry_delay_ms) {
  LOG_INFO("[Client] Init the client " << clientAddress_);
}

bool Client::CreateFile(const std::string& fileName) {
  int retries = 5;
  while (retries >= 0) {  // retry pattern
    ::grpc::ClientContext context;
    mini_fs::CreateFileRequest req;
    req.set_filename(fileName);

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
    else if (!rep.success() || rep.chunk_handle().empty() ||
             rep.replica_locations_size() == 0) {
      LOG_INFO("[Client] Master Reply: The chunk server is not enough, wait..");
    }
    // 3. Communication succeeded, and Master successfully allocated machines
    else {
      LOG_INFO("[Client] The file has been created successfully");
      LOG_INFO("The chunk handle is " << rep.chunk_handle());
      return true;
    }

    retries--;
    std::this_thread::sleep_for(std::chrono::seconds(retry_delay_ms_));
  }
  return false;
}

bool Client::GetChunkLocationFromMaster(
    const std::string& filename, int32_t chunk_index,
    std::string& out_chunk_handle, std::string& primary_ip,
    std::vector<std::string>& secondary_ips) {
  // we will send a request to the master service `GetChunkLocation`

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
  LOG_INFO("[Client] Secondary : ");
  for (int idx = 0; idx < rep.secondary_locations_size(); idx++) {
    secondary_ips.push_back(rep.secondary_locations(idx));
    LOG_INFO(secondary_ips[idx]);
  }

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