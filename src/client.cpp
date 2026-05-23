#include "client.h"

#include <thread>

#include "utils/logger.h"

using namespace mini_fs;

Client::Client(std::shared_ptr<grpc::Channel> channel,
               std::string clientAddress, int retry_delay_ms)
    : stub_(mini_fs::MasterService::NewStub(channel)),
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
    ::grpc::Status status = stub_->CreateFile(&context, req, &rep);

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
      LOG_INFO(
          "[Client] The file has been created successfully, the chunk "
          "handle is "
          << rep.chunk_handle());
      // ... (print IP and other success logic) ...
      return true;
    }

    retries--;
    std::this_thread::sleep_for(std::chrono::seconds(retry_delay_ms_));
  }
  return false;
}