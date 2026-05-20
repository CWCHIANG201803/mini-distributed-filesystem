#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {
class ChunkServer {
 public:
  ChunkServer(std::shared_ptr<grpc::Channel> channel,
              std::string serverAddress = "");
  void Start();
  bool SendHeartbeatOnce();

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::atomic<bool> is_running_{true};
  std::string serverAddress_;
};

}  // namespace mini_fs
