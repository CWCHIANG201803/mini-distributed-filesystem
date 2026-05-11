#ifndef GFS_LITE_MASTER_H_
#define GFS_LITE_MASTER_H_

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <shared_mutex>
#include <thread>
#include <unordered_map>

#include "gfs.grpc.pb.h"
#include "namespace_manager.h"
#include "wal_manager.h"

enum class ServerState { ALIVE, STALE, DEAD };

struct LeaseInfo {
  std::string primary;
  std::vector<std::string> secondaries;
  std::chrono::steady_clock::time_point expiration_time;
};

struct ChunkServerInfo {
  ServerState state;
  std::chrono::steady_clock::time_point last_heartbeat;
  // 之後還可以放 capacity, used_space 等等
};

class MasterServiceTest;  // forward declaration

namespace mini_fs {
class Master : public mini_fs::MasterService::Service {
  friend class ::MasterServiceTest;

 public:
  Master(std::unique_ptr<IWALManager> wal_manager,
         bool run_background_threads = true);
  Master(const std::string& wal_path = "/tmp/gfs_master.log",
         bool run_background_threads = true);
  ~Master();
  ::grpc::Status SendHeartbeat(::grpc::ServerContext* context,
                               const ::mini_fs::HeartbeatRequest* request,
                               ::mini_fs::HeartbeatReply* response) override;
  ::grpc::Status CreateFile(grpc::ServerContext* context,
                            const mini_fs::CreateFileRequest* request,
                            mini_fs::CreateFileReply* response) override;
  ::grpc::Status GetChunkLocation(
      ::grpc::ServerContext* context,
      const ::mini_fs::GetChunkLocationRequest* request,
      ::mini_fs::GetChunkLocationReply* response) override;

 private:
  std::unordered_map<std::string, ChunkServerInfo> chunk_server_info_;

  // key: chunk_handler, val: list of replica locations
  std::unordered_map<std::string, std::vector<std::string>>
      chunk_handler_replica_map_;
  std::shared_mutex mtx_;
  std::atomic<bool> is_running_{true};

  std::thread sweeper_thread_;
  void SweeperLoop();

  std::unique_ptr<MetadataNode> root_;
  std::shared_mutex tree_mtx_;

  NamespaceManager namespace_manager_;

  std::atomic<uint64_t> next_chunk_handle_{1000};
  bool run_background_threads_;

  std::unordered_map<std::string, LeaseInfo> chunk_leases_;
  std::unique_ptr<IWALManager> wal_manager_;
};
}  // namespace mini_fs

#endif  // GFS_LITE_MASTER_H_