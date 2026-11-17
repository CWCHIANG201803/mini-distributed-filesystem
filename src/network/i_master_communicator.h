#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {
// master call the service provided by the chunk server
class MasterChunkServerCommunicator {
 public:
  virtual ~MasterChunkServerCommunicator() = default;

  virtual grpc::Status GrantLease(grpc::ClientContext* context,
                                  const std::string& target_ip,
                                  const mini_fs::GrantLeaseRequest& request,
                                  mini_fs::GrantLeaseReply* reply) = 0;

  virtual grpc::Status CloneChunk(grpc::ClientContext* context,
                                  const std::string& target_ip,
                                  const mini_fs::CloneChunkRequest& request,
                                  mini_fs::CloneChunkReply* reply) = 0;
};

}  // namespace mini_fs