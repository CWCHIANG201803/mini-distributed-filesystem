#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <unordered_map>
#include <shared_mutex>

class Master : public gfs::MasterService::Service
{
public:
    Master();
    ::grpc::Status SendHeartbeat(::grpc::ServerContext *context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response) override;

private:
    std::unordered_map<std::string, int> chunkServerInfo_;
    std::shared_mutex mtx_;
};