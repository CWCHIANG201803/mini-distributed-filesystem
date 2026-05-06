#ifndef GFS_LITE_CHUNK_SERVER_H_
#define GFS_LITE_CHUNK_SERVER_H_

#include <grpcpp/grpcpp.h>

#include <memory>

#include "file_system.h"
#include "gfs.grpc.pb.h"
#include "staging_buffer.h"

// 建立一個專屬於 ChunkServer 與 Master 溝通的小介面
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

namespace mini_fs {

class ChunkServer : public mini_fs::ChunkServerService::Service {
 public:
  ChunkServer(std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
              const std::string& server_address,
              std::shared_ptr<IFileSystem> fs);
  void Start();
  bool SendHeartbeatOnce();
  ::grpc::Status WriteChunk(::grpc::ServerContext* context,
                            const ::mini_fs::WriteChunkRequest* request,
                            ::mini_fs::WriteChunkReply* response) override;

  ::grpc::Status ReadChunk(::grpc::ServerContext* context,
                           const ::mini_fs::ReadChunkRequest* request,
                           ::mini_fs::ReadChunkReply* response) override;

  ::grpc::Status PushData(::grpc::ServerContext* context,
                          const ::mini_fs::PushDataRequest* request,
                          ::mini_fs::PushDataReply* response) override;

 private:
  // std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::atomic<bool> is_running_{true};
  std::string server_address_;
  std::shared_ptr<IFileSystem> fs_;
  std::unique_ptr<ChunkServerMasterCommunicator> master_comm_;
  StagingBuffer stag_buffer_;
};

}  // namespace mini_fs

#endif  // GFS_LITE_CHUNK_SERVER_H_