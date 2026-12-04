#ifndef MINI_FS_CHUNK_SERVER_H_
#define MINI_FS_CHUNK_SERVER_H_

#include <grpcpp/grpcpp.h>

#include <condition_variable>
#include <functional>  // 引入 function
#include <memory>
#include <queue>
#include <stop_token>
#include <thread>
#include <vector>

#include "fs/file_system.h"
#include "mini_fs.grpc.pb.h"
#include "network/chunkserver_communicators.h"
#include "staging_buffer.h"
#include "utils/constants.h"

namespace mini_fs {
using TimeProvider = std::function<std::chrono::steady_clock::time_point()>;

class ChunkServer : public mini_fs::ChunkServerService::Service {
 public:
  ChunkServer(std::unique_ptr<ChunkServerMasterCommunicator> master_comm,
              std::unique_ptr<ChunkServerPeerCommunicator> peer_comm,
              const std::string& serverAddress, std::shared_ptr<IFileSystem> fs,
              TimeProvider time_provider = std::chrono::steady_clock::now,
              uint32_t io_thread_count = 4,
              uint64_t lease_ttl_seconds =
                  mini_fs::constants::master::LEASE_TTL_SECONDS);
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

  ::grpc::Status CloneChunk(::grpc::ServerContext* context,
                            const ::mini_fs::CloneChunkRequest* request,
                            ::mini_fs::CloneChunkReply* response) override;

  void EnqueueIOTask(std::function<void()> task);

 private:
  void HeartbeatLoop(std::stop_token stop_token);
  void IOWorkerLoop(std::stop_token stoken);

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

  // 🌟 新增：Producer-Consumer Queue 相關成員
  std::queue<std::function<void()>> io_queue_;
  std::mutex queue_mutex_;
  std::condition_variable_any queue_cv_;  // 支援 std::stop_token 的 CV

  std::vector<std::jthread> io_workers_;
  uint64_t lease_ttl_seconds_;
};

}  // namespace mini_fs

#endif