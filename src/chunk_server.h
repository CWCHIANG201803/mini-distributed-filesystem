#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <memory>
#include "file_system.h"

class ChunkServer : public gfs::ChunkServerService::Service
{
public:
    ChunkServer(std::shared_ptr<grpc::Channel> channel, const std::string& server_address, std::shared_ptr<IFileSystem> fs);
    void Start();
    bool SendHeartbeatOnce();
    ::grpc::Status WriteChunk(::grpc::ServerContext* context, const ::gfs::WriteChunkRequest* request, ::gfs::WriteChunkReply* response) override;

private:
    std::unique_ptr<gfs::MasterService::Stub> stub_;
    std::atomic<bool> is_running_{true};
    std::string server_address_;
    std::shared_ptr<IFileSystem> fs_;
};