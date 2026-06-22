#ifndef MINI_FS_CHUNK_SERVER_H_
#define MINI_FS_CHUNK_SERVER_H_

#include <grpcpp/grpcpp.h>

#include <memory>

#include "file_system.h"
#include "mini_fs.grpc.pb.h"
#include "staging_buffer.h"

namespace mini_fs {

/**
 * WHY DO WE NEED THIS INTERFACE / ADAPTER?
 * * 1. Dependency Inversion Principle (DIP):
 * Instead of letting the high-level 'ChunkServer' depend directly on a concrete
 * gRPC implementation ('GrpcChunkServerMasterCommunicator'), we introduce this
 * abstract interface. Now, both the server and the network stack depend on this
 * shared abstraction.
 * * 2. Strict Boundary & Principle of Least Privilege:
 * By accepting the interface type in the constructor, we constrain
 * 'ChunkServer's access strictly to the scoped operations defined here (e.g.,
 * SendHeartbeat). The server remains completely oblivious to underlying network
 * details like gRPC channels, stubs, or serialization.
 * * BENEFITS:
 * * - Enhanced Testability (Seamless Mock Injection):
 * We can effortlessly substitute the live gRPC communicator with a mock object
 * ('MockChunkServerMasterCommunicator') during unit tests using Google Mock.
 * This allows us to isolate and test the business logic of 'ChunkServer'
 * without spinning up real network sockets or gRPC servers.
 * * - Architectural Decoupling:
 * If we decide to swap out gRPC for another communication protocol (e.g.,
 * HTTP/REST or an in-memory queue for local simulation) in the future,
 * 'ChunkServer's core logic remains untouched. Only a new implementation of
 * this interface needs to be supplied.
 */
class ChunkServerMasterCommunicator {
 public:
  virtual ~ChunkServerMasterCommunicator() = default;

  // 只需要宣告我們會用到的功能！
  virtual grpc::Status SendHeartbeat(grpc::ClientContext* context,
                                     const mini_fs::HeartbeatRequest& request,
                                     mini_fs::HeartbeatReply* reply) = 0;
};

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

class IPushDataStream {
 public:
  virtual ~IPushDataStream() = default;

  // 不斷寫入碎塊
  virtual bool Write(const mini_fs::PushDataRequest& request) = 0;

  // 寫完收工，並等待下一站回傳最終的 Status
  virtual grpc::Status Finish() = 0;
};

class ChunkServerPeerCommunicator {
 public:
  virtual ~ChunkServerPeerCommunicator() = default;

  virtual std::unique_ptr<IPushDataStream> OpenPushDataStream(
      const std::string& target_ip) = 0;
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

class ChunkServer : public mini_fs::ChunkServerService::Service {
 public:
  ChunkServer(std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
              std::unique_ptr<ChunkServerPeerCommunicator> peer_comm,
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
  ::grpc::Status PushData(
      ::grpc::ServerContext* context,
      ::grpc::ServerReader<::mini_fs::PushDataRequest>* reader,
      ::mini_fs::PushDataReply* response) override;

  ::grpc::Status PushDataInternal(
      std::function<bool(mini_fs::PushDataRequest*)> read_next,
      ::mini_fs::PushDataReply* response);

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::atomic<bool> is_running_{true};
  std::string serverAddress_;
  std::shared_ptr<IFileSystem> fs_;
  std::unique_ptr<ChunkServerMasterCommunicator> master_comm_;
  StagingBuffer stag_buffer_;
  std::unique_ptr<ChunkServerPeerCommunicator> peer_comm_;
};

}  // namespace mini_fs

#endif