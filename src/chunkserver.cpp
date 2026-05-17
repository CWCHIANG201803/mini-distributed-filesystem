#include "chunkserver.h"

#include <thread>
using namespace mini_fs;

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel)
    : stub_(mini_fs::MasterService::NewStub(channel)) {
  std::cout << "init the chunk server" << std::endl;
}

void ChunkServer::Start() {
  std::cout << "run start to send heartbeat msg!" << std::endl;
  while (true) {
    ::grpc::ClientContext context;
    mini_fs::HeartbeatRequest req;
    req.set_chunkserver_id("192.168.1.100:50051");

    mini_fs::HeartbeatReply rep;
    ::grpc::Status status = stub_->SendHeartbeat(&context, req, &rep);
    if (!status.ok()) {
      std::cout << "fail to connect to the master! Retrying in 5s..."
                << std::endl;
      std::this_thread::sleep_for(std::chrono::seconds(5));
      continue;
    }
    std::cout << "Heartbeat sent successfully!" << std::endl;

    std::this_thread::sleep_for(std::chrono::seconds(5));
  }
}