#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>

#include "i_push_data_stream.h"
#include "mini_fs.grpc.pb.h"

namespace mini_fs {

class ClientMasterCommunicator {
 public:
  virtual ~ClientMasterCommunicator() = default;
  virtual grpc::Status CreateFile(grpc::ClientContext* context,
                                  const mini_fs::CreateFileRequest& request,
                                  mini_fs::CreateFileReply* reply) = 0;
  virtual grpc::Status AllocateChunk(
      grpc::ClientContext* context,
      const mini_fs::AllocateChunkRequest& request,
      mini_fs::AllocateChunkReply* reply) = 0;
  virtual grpc::Status GetChunkLocation(
      grpc::ClientContext* context,
      const mini_fs::GetChunkLocationRequest& request,
      mini_fs::GetChunkLocationReply* reply) = 0;

  virtual grpc::Status DeleteFile(grpc::ClientContext* context,
                                  const mini_fs::DeleteFileRequest& request,
                                  mini_fs::DeleteFileReply* reply) = 0;

  virtual grpc::Status CreateSnapshot(grpc::ClientContext* context,
                                      const ::mini_fs::SnapshotRequest& request,
                                      mini_fs::SnapshotResponse* response) = 0;
};

class ClientChunkServerCommunicator {
 public:
  virtual ~ClientChunkServerCommunicator() = default;
  virtual grpc::Status ReadChunk(const std::string& chunkserver_ip,
                                 grpc::ClientContext* context,
                                 const mini_fs::ReadChunkRequest& request,
                                 mini_fs::ReadChunkReply* reply) = 0;

  virtual grpc::Status WriteChunk(const std::string& chunkserver_ip,
                                  grpc::ClientContext* context,
                                  const mini_fs::WriteChunkRequest& request,
                                  mini_fs::WriteChunkReply* reply) = 0;
  // 在 IClientChunkServerCommunicator 介面中：
  // 刪除原本的 virtual grpc::Status PushData(...) = 0;
  virtual std::unique_ptr<IPushDataStream> OpenPushDataStream(
      const std::string& ip) = 0;

 private:
  std::unique_ptr<mini_fs::ChunkServerService::Stub> stub_;
};

}  // namespace mini_fs