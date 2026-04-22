#include "chunkserver.h"
#include <thread>

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel) : stub_(gfs::MasterService::NewStub(channel))
{
    std::cout << "init the chunk server" << std::endl;
}

void ChunkServer::Start()
{
    std::cout << "run start to send heartbeat msg!" << std::endl;
}