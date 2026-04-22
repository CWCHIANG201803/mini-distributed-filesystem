#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <memory>

class ChunkServer
{
public:
    ChunkServer(std::shared_ptr<grpc::Channel> channel);
    void Start();

private:
    std::unique_ptr<gfs::MasterService::Stub> stub_;
};