#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {
class Client {
 public:
  Client(std::shared_ptr<grpc::Channel> channel, std::string clientAddress = "",
         int retry_delay_ms = 3000);
  bool CreateFile(const std::string& fileName);

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::string clientAddress_;
  int retry_delay_ms_;
};
}  // namespace mini_fs
