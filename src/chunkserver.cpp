#include "chunkserver.h"
#include <thread>

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel, std::string serverAddress) : stub_(gfs::MasterService::NewStub(channel)), serverAddress_(serverAddress)
{
    std::cout << "[ChunkServer] Init the chunk server " << serverAddress_ << std::endl;
}

bool ChunkServer::SendHeartbeatOnce()
{
    ::grpc::ClientContext context;
    gfs::HeartbeatRequest req;
    req.set_chunkserver_id(serverAddress_);

    gfs::HeartbeatReply rep;
    ::grpc::Status status = stub_->SendHeartbeat(&context, req, &rep);
    if (!status.ok())
    {
        std::cout << "fail to connect to the master! Retrying in 5s..." << std::endl;
        return false;
    }
    return rep.success();
}

void ChunkServer::Start()
{
    std::cout << "[ChunkServer] the server " << serverAddress_ << " run start to send heartbeat msg!" << std::endl;
    while (is_running_)
    {
        SendHeartbeatOnce();
        std::this_thread::sleep_for(std::chrono::seconds(5));
    }
}