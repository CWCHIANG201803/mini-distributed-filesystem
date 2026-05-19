#include "chunkserver.h"

#include <thread>

#include "utils/logger.h"
using namespace mini_fs;

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel)
    : stub_(mini_fs::MasterService::NewStub(channel)) {
  LOG_INFO("Init the chunk server");
}

void ChunkServer::Start() {
  LOG_INFO("run start to send heartbeat msg!");
  while (true) {
    ::grpc::ClientContext context;
    mini_fs::HeartbeatRequest req;
    req.set_chunkserver_id("192.168.1.100:50051");

    mini_fs::HeartbeatReply rep;
    ::grpc::Status status = stub_->SendHeartbeat(&context, req, &rep);
    if (!status.ok()) {
      LOG_INFO("fail to connect to the master! Retrying in 5s...");
      std::this_thread::sleep_for(std::chrono::seconds(5));
      continue;
    }
    LOG_INFO("Heartbeat sent successfully!");

    std::this_thread::sleep_for(std::chrono::seconds(5));
  }
}