#include "master.h"
#include <thread>

Master::Master()
{
    std::cout << "init the master" << std::endl;
}

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext *context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response)
{
    return ::grpc::Status::OK;
}