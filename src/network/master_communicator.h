#pragma once
#include <grpcpp/grpcpp.h>

#include <memory>
#include <string>

#include "i_master_communicator.h"

namespace mini_fs {

// 輕量級實作
class GrpcMasterChunkServerCommunicator : public MasterChunkServerCommunicator {
 public:
  grpc::Status GrantLease(grpc::ClientContext* context,
                          const std::string& target_ip,
                          const mini_fs::GrantLeaseRequest& request,
                          mini_fs::GrantLeaseReply* reply) override {
    // 貫徹專案風格：動態建立 Channel 與 Stub，不搞複雜的 Cache
    auto channel =
        grpc::CreateChannel(target_ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);

    // 真正的 gRPC 呼叫
    return stub->GrantLease(context, request, reply);
  }

  grpc::Status CloneChunk(grpc::ClientContext* context,
                          const std::string& target_ip,
                          const mini_fs::CloneChunkRequest& request,
                          mini_fs::CloneChunkReply* reply) override {
    auto channel =
        grpc::CreateChannel(target_ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);

    return stub->CloneChunk(context, request, reply);
  }
};

}  // namespace mini_fs