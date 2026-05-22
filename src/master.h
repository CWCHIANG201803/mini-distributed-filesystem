#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <shared_mutex>
#include <thread>
#include <unordered_map>

#include "mini_fs.grpc.pb.h"
#include "namespace_manager.h"

namespace mini_fs {

enum class ServerState { ALIVE, STALE, DEAD };

struct ChunkServerInfo {
  ServerState state;
  std::chrono::steady_clock::time_point last_heartbeat;
  // 之後還可以放 capacity, used_space 等等
};

class Master : public mini_fs::MasterService::Service {
 public:
  Master(bool run_background_threads = true);
  ~Master();
  ::grpc::Status SendHeartbeat(::grpc::ServerContext* context,
                               const ::mini_fs::HeartbeatRequest* request,
                               ::mini_fs::HeartbeatReply* response) override;
  ::grpc::Status CreateFile(grpc::ServerContext* context,
                            const ::mini_fs::CreateFileRequest* request,
                            ::mini_fs::CreateFileReply* response) override;
  ::grpc::Status GetChunkLocation(
      ::grpc::ServerContext* context,
      const ::mini_fs::GetChunkLocationRequest* request,
      ::mini_fs::GetChunkLocationReply* response) override;

 private:
  std::unordered_map<std::string, ChunkServerInfo> chunkServerInfo_;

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
  std::atomic<uint64_t> nextChunkHandle_{1000};
  // This flag is for testability
  // Under the context of testing, we should isolate any failure caused by
  // chunkserver.
  bool run_background_threads_;
};

}  // namespace mini_fs
