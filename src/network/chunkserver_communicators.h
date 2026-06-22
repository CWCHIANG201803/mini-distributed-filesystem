#pragma once
#include <memory>

#include "i_chunkserver_communicators.h"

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

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
};

class GrpcPushDataStream : public IPushDataStream {
 public:
  // 建構子：在出生的瞬間，就把 gRPC 的 Writer 開起來
  explicit GrpcPushDataStream(
      std::unique_ptr<mini_fs::ChunkServerService::Stub> stub)
      : stub_(std::move(stub)) {
    // 啟動 gRPC Client-Side Streaming
    writer_ = stub_->PushData(&context_, &reply_);
  }
  virtual ~GrpcPushDataStream() = default;

  bool Write(const mini_fs::PushDataRequest& request) override {
    return writer_->Write(request);
  }

  grpc::Status Finish() override {
    writer_->WritesDone();     // 告訴下一站：我傳完了！
    return writer_->Finish();  // 等待下一站回傳 OK
  }

 private:
  // 💀 這三個物件的生命週期必須完全綁在一起！
  grpc::ClientContext context_;
  mini_fs::PushDataReply reply_;
  std::unique_ptr<mini_fs::ChunkServerService::Stub> stub_;
  std::unique_ptr<grpc::ClientWriter<mini_fs::PushDataRequest>> writer_;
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