#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {

class ClientMasterCommunicator {
 public:
  virtual ~ClientMasterCommunicator() = default;
  virtual grpc::Status CreateFile(grpc::ClientContext* context,
                                  const mini_fs::CreateFileRequest& request,
                                  mini_fs::CreateFileReply* reply) = 0;

  virtual grpc::Status GetChunkLocation(
      grpc::ClientContext* context,
      const mini_fs::GetChunkLocationRequest& request,
      mini_fs::GetChunkLocationReply* reply) = 0;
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
  virtual grpc::Status PushData(const std::string& chunkserver_ip,
                                grpc::ClientContext* context,
                                const mini_fs::PushDataRequest& request,
                                mini_fs::PushDataReply* reply) = 0;

 private:
  std::unique_ptr<mini_fs::ChunkServerService::Stub> stub_;
};

}  // namespace mini_fs