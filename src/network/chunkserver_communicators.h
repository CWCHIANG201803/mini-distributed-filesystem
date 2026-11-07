#pragma once
#include <memory>

#include "i_chunkserver_communicators.h"
#include "push_data_stream.h"

namespace mini_fs {
class GrpcChunkServerMasterCommunicator : public ChunkServerMasterCommunicator {
 public:
  explicit GrpcChunkServerMasterCommunicator(
      std::shared_ptr<grpc::Channel> channel)
      : stub_(mini_fs::MasterService::NewStub(channel)) {}

  grpc::Status SendHeartbeat(grpc::ClientContext* context,
                             const mini_fs::HeartbeatRequest& request,
                             mini_fs::HeartbeatReply* reply) override {
    // 這裡才真正呼叫底層的 gRPC Stub
    return stub_->SendHeartbeat(context, request, reply);
  }

  grpc::Status ReportCloneComplete(
      grpc::ClientContext* context,
      const mini_fs::ReportCloneCompleteRequest& request,
      mini_fs::ReportCloneCompleteReply* reply) override {
    return stub_->ReportCloneComplete(context, request, reply);
  }

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
};

class GrpcChunkServerPeerCommunicator : public ChunkServerPeerCommunicator {
 public:
  explicit GrpcChunkServerPeerCommunicator(
      std::shared_ptr<grpc::Channel> channel)
      : stub_(mini_fs::ChunkServerService::NewStub(channel)) {}

  std::unique_ptr<IPushDataStream> OpenPushDataStream(
      const std::string& target_ip) override {
    auto channel =
        grpc::CreateChannel(target_ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);

    // 把 stub 丟進我們剛剛寫好的水管封裝裡
    return std::make_unique<GrpcPushDataStream>(std::move(stub));
  }

 private:
  std::unique_ptr<mini_fs::ChunkServerService::Stub> stub_;
};
}  // namespace mini_fs