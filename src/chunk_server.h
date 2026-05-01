#ifndef GFS_LITE_CHUNK_SERVER_H_
#define GFS_LITE_CHUNK_SERVER_H_

#include <grpcpp/grpcpp.h>

#include <memory>

#include "file_system.h"
#include "gfs.grpc.pb.h"

class ChunkServer : public gfs::ChunkServerService::Service {
 public:
  ChunkServer(std::shared_ptr<grpc::Channel> channel,
              const std::string& server_address,
              std::shared_ptr<IFileSystem> fs);
  void Start();
  bool SendHeartbeatOnce();
  ::grpc::Status WriteChunk(::grpc::ServerContext* context,
                            const ::gfs::WriteChunkRequest* request,
                            ::gfs::WriteChunkReply* response) override;

  ::grpc::Status ReadChunk(::grpc::ServerContext* context,
                           const ::gfs::ReadChunkRequest* request,
                           ::gfs::ReadChunkReply* response) override;

 private:
  std::unique_ptr<gfs::MasterService::Stub> stub_;
  std::atomic<bool> is_running_{true};
  std::string server_address_;
  std::shared_ptr<IFileSystem> fs_;
};

#endif  // GFS_LITE_CHUNK_SERVER_H_