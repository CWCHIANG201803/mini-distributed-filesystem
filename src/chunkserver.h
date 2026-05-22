#include <grpcpp/grpcpp.h>

#include <memory>

#include "file_system.h"
#include "mini_fs.grpc.pb.h"

namespace mini_fs {
class ChunkServer : public mini_fs::ChunkServerService::Service {
 public:
  ChunkServer(std::shared_ptr<grpc::Channel> channel,
              const std::string& serverAddress,
              std::shared_ptr<IFileSystem> fs);
  void Start();
  bool SendHeartbeatOnce();
  ::grpc::Status WriteChunk(::grpc::ServerContext* context,
                            const ::mini_fs::WriteChunkRequest* request,
                            ::mini_fs::WriteChunkReply* response) override;
  ::grpc::Status ReadChunk(::grpc::ServerContext* context,
                           const ::mini_fs::ReadChunkRequest* request,
                           ::mini_fs::ReadChunkReply* response) override;

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::atomic<bool> is_running_{true};
  std::string serverAddress_;
  std::shared_ptr<IFileSystem> fs_;
};

}  // namespace mini_fs
