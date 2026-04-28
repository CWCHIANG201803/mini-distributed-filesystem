#include "chunkserver.h"
#include <thread>
#include "logger.h"

ChunkServer::ChunkServer(std::shared_ptr<grpc::Channel> channel, std::string serverAddress) : stub_(gfs::MasterService::NewStub(channel)), serverAddress_(serverAddress)
{
    LOG_INFO("[ChunkServer] Init the chunk server " << serverAddress_);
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
        LOG_INFO("fail to connect to the master! Retrying in 5s...");
        return false;
    }
    return rep.success();
}

void ChunkServer::Start()
{
    LOG_INFO("[ChunkServer] the server " << serverAddress_ << " run start to send heartbeat msg!");
    while (is_running_)
    {
        SendHeartbeatOnce();
        std::this_thread::sleep_for(std::chrono::seconds(5));
    }
}