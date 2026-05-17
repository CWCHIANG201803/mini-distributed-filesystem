#include "chunkserver.h"

#include <thread>
using namespace mini_fs;

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel)
    : stub_(mini_fs::MasterService::NewStub(channel)) {
  std::cout << "init the chunk server" << std::endl;
}

void ChunkServer::Start() {
  std::cout << "run start to send heartbeat msg!" << std::endl;
}