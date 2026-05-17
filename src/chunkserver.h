#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {
class ChunkServer {
 public:
  ChunkServer(std::shared_ptr<grpc::Channel> channel);
  void Start();

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
};

}  // namespace mini_fs
