#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <memory>

class ChunkServer
{
public:
    ChunkServer(std::shared_ptr<grpc::Channel> channel, std::string serverAddress = "");
    void Start();
    bool SendHeartbeatOnce();

private:
    std::unique_ptr<gfs::MasterService::Stub> stub_;
    std::atomic<bool> is_running_{true};
    std::string serverAddress_;
};