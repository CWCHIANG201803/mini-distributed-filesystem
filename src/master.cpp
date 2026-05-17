#include "master.h"

#include <thread>

using namespace mini_fs;

Master::Master() { std::cout << "init the master" << std::endl; }

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext* context,
                                     const ::mini_fs::HeartbeatRequest* request,
                                     ::mini_fs::HeartbeatReply* response) {
  return ::grpc::Status::OK;
}