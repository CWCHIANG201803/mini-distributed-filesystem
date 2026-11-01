#ifndef MINI_FS_CHUNK_SERVER_H_
#define MINI_FS_CHUNK_SERVER_H_

#include <grpcpp/grpcpp.h>

#include <condition_variable>
#include <functional>  // 引入 function
#include <memory>
#include <stop_token>
#include <thread>

#include "fs/file_system.h"
#include "mini_fs.grpc.pb.h"
#include "network/chunkserver_communicators.h"
#include "staging_buffer.h"

namespace mini_fs {
using TimeProvider = std::function<std::chrono::steady_clock::time_point()>;

class ChunkServer : public mini_fs::ChunkServerService::Service {
 public:
  ChunkServer(std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
              std::unique_ptr<ChunkServerPeerCommunicator> peer_comm,
              const std::string& serverAddress, std::shared_ptr<IFileSystem> fs,
              TimeProvider time_provider = std::chrono::steady_clock::now);
  ~ChunkServer() = default;  // RAII 自動接管
  void Start();
  bool SendHeartbeatOnce();
  void Stop();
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

  ::grpc::Status GrantLease(::grpc::ServerContext* context,
                            const ::mini_fs::GrantLeaseRequest* request,
                            ::mini_fs::GrantLeaseReply* response) override;

  ::grpc::Status PushDataInternal(
      std::function<bool(mini_fs::PushDataRequest*)> read_next,
      ::mini_fs::PushDataReply* response);

 private:
  void HeartbeatLoop(std::stop_token stop_token);
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::atomic<bool> is_running_{true};
  std::string serverAddress_;
  std::shared_ptr<IFileSystem> fs_;
  std::unique_ptr<ChunkServerMasterCommunicator> master_comm_;
  StagingBuffer stag_buffer_;
  std::unique_ptr<ChunkServerPeerCommunicator> peer_comm_;
  std::unordered_map<std::string, std::chrono::steady_clock::time_point>
      active_primary_leases_;
  mutable std::shared_mutex lease_mtx_;

  std::condition_variable_any cv_heartbeat_;
  mutable std::mutex heartbeat_mutex_;
  std::jthread heartbeat_thread_;
  TimeProvider time_provider_;
};

}  // namespace mini_fs

#endif