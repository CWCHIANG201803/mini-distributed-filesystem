#pragma once
#include <memory>

#include "i_push_data_stream.h"

namespace mini_fs {

class GrpcPushDataStream : public IPushDataStream {
 public:
  // 建構子：在出生的瞬間，就把 gRPC 的 Writer 開起來
  explicit GrpcPushDataStream(
      std::shared_ptr<mini_fs::ChunkServerService::Stub> stub)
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
  std::shared_ptr<mini_fs::ChunkServerService::Stub> stub_;
  std::unique_ptr<grpc::ClientWriter<mini_fs::PushDataRequest>> writer_;
};

}  // namespace mini_fs
