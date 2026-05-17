#include <grpcpp/grpcpp.h>

#include <shared_mutex>
#include <unordered_map>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {
class Master : public mini_fs::MasterService::Service {
 public:
  Master();
  ::grpc::Status SendHeartbeat(::grpc::ServerContext* context,
                               const ::mini_fs::HeartbeatRequest* request,
                               ::mini_fs::HeartbeatReply* response) override;

 private:
  std::unordered_map<std::string, int> chunkServerInfo_;
  std::shared_mutex mtx_;
};
}  // namespace mini_fs
