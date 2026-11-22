#ifndef MINI_FS_MASTER_H_
#define MINI_FS_MASTER_H_

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <shared_mutex>
#include <stop_token>
#include <thread>
#include <unordered_map>

#include "chunk_manager.h"
#include "coroutine_timer_queue.h"
#include "cow_coordinator.h"
#include "lease_info.h"
#include "mini_fs.grpc.pb.h"
#include "namespace_manager.h"
#include "network/master_communicator.h"
#include "utils/constants.h"
#include "utils/thread_pool.h"
#include "wal_manager.h"

namespace mini_fs {

enum class ServerState { ALIVE, STALE, DEAD };

struct ChunkServerInfo {
  ServerState state;
  std::chrono::steady_clock::time_point last_heartbeat;
  uint64_t used_space;
  uint64_t total_space;
};

using TimeProvider = std::function<std::chrono::steady_clock::time_point()>;

/*
 * ============================================================================
 * DEVELOPER NOTE: Forward Declarations and the `friend` Keyword
 * ============================================================================
 *
 * The Core Concept (Implicit Forward Declaration):
 * In C++, the `friend` keyword inherently acts as an implicit forward
 * declaration. When the compiler encounters `friend class X;`, it automatically
 * registers `X` as a valid class within the *current enclosing namespace*,
 * even if it hasn't seen `X` before.
 *
 * 1. When you DO NOT need an explicit forward declaration:
 *    - Condition: The test class (e.g., MasterServiceTest) and the production
 *      class (Master) strictly share the EXACT SAME namespace.
 *    - Why: When the compiler processes `friend class MasterServiceTest;`
 *      inside `namespace mini_fs`, it implicitly forward-declares
 *      `mini_fs::MasterServiceTest`. Because the test implementation is wrapped
 *      inside `namespace mini_fs { ... }`, the compiler perfectly matches them.
 *    - Action: You can safely omit the standalone `class MasterServiceTest;`
 *      forward declaration above the production class.
 *
 * 2. When you DO need a fully-qualified declaration:
 *    - Condition: The test class is in the global namespace (or a different
 *      namespace), while the production class is inside a specific namespace.
 *    - Why: Without a namespace wrapper, the test class is defined as
 *      `::MasterServiceTest` (global). However, the `friend class X;` statement
 *      in the header implicitly creates a completely different, local class
 *      named `mini_fs::MasterServiceTest`. The compiler treats them as two
 *      unrelated classes, thus denying your test class access to private
 * members.
 *    - Solution: You must bypass the implicit namespace resolution by providing
 *      an explicit, fully-qualified path: `friend class ::MasterServiceTest;`
 *
 * Best Practice:
 * Always place test fixtures inside the exact same namespace as the production
 * code. It prevents namespace pollution, avoids ambiguous reference errors,
 * and keeps header files clean without the need for redundant forward
 * declarations.
 * ============================================================================
 */

// We don't need use explicit forward declaration here because namespace for
// class and its testing fixture class are identical.
// class MasterServiceTest;
class Master : public mini_fs::MasterService::Service {
 public:
  Master(std::unique_ptr<IWALManager> wal_manager,
         std::unique_ptr<MasterChunkServerCommunicator> cs_comm,
         bool run_background_threads = true,
         uint64_t trash_ttl_seconds =
             mini_fs::constants::master::TRASH_TTL_SECONDS,
         uint64_t lease_ttl_seconds =
             mini_fs::constants::master::LEASE_TTL_SECONDS,
         TimeProvider time_provider = std::chrono::steady_clock::now);
  Master(const std::string& wal_path = "/tmp/mini_fs_master.log",
         std::unique_ptr<MasterChunkServerCommunicator> cs_comm = nullptr,
         bool run_background_threads = true,
         uint64_t trash_ttl_seconds =
             mini_fs::constants::master::TRASH_TTL_SECONDS,
         uint64_t lease_ttl_seconds =
             mini_fs::constants::master::LEASE_TTL_SECONDS,
         TimeProvider time_provider = std::chrono::steady_clock::now);
  ~Master();
  ::grpc::Status SendHeartbeat(::grpc::ServerContext* context,
                               const ::mini_fs::HeartbeatRequest* request,
                               ::mini_fs::HeartbeatReply* response) override;
  ::grpc::Status CreateFile(::grpc::ServerContext* context,
                            const ::mini_fs::CreateFileRequest* request,
                            ::mini_fs::CreateFileReply* response) override;
  ::grpc::Status AllocateChunk(::grpc::ServerContext* context,
                               const ::mini_fs::AllocateChunkRequest* request,
                               mini_fs::AllocateChunkReply* reply) override;
  ::grpc::Status GetChunkLocation(
      ::grpc::ServerContext* context,
      const ::mini_fs::GetChunkLocationRequest* request,
      ::mini_fs::GetChunkLocationReply* response) override;

  ::grpc::Status DeleteFile(::grpc::ServerContext* context,
                            const ::mini_fs::DeleteFileRequest* request,
                            ::mini_fs::DeleteFileReply* response) override;

  ::grpc::Status CreateSnapshot(::grpc::ServerContext* context,
                                const ::mini_fs::SnapshotRequest* request,
                                ::mini_fs::SnapshotResponse* response) override;

  ::grpc::Status ReportCloneComplete(
      ::grpc::ServerContext* context,
      const ::mini_fs::ReportCloneCompleteRequest* request,
      ::mini_fs::ReportCloneCompleteReply* reply) override;

  void SweepOnce();

  std::optional<LeaseInfo> GetLeaseState(const std::string& chunk_handle);

 private:
  std::unordered_map<std::string, ChunkServerInfo> chunk_server_info_;

  // chunk server communicator
  std::unique_ptr<MasterChunkServerCommunicator> cs_comm_;

  std::shared_mutex mtx_;

  std::condition_variable_any cv_sweeper_;
  mutable std::mutex sweeper_mutex_;
  std::jthread sweeper_thread_;
  void SweeperLoop(std::stop_token stop_token);

  std::vector<std::string> GetAliveServers(const std::string& chunk_handle);
  bool SendGrantLeaseRPC(const std::string& target_ip,
                         const std::string& chunk_handle,
                         int lease_duration_seconds);
  std::unique_ptr<MetadataNode> root_;
  std::shared_mutex tree_mtx_;

  NamespaceManager namespace_manager_;
  ChunkManager chunk_manager_;

  // This flag is for testability
  // Under the context of testing, we should isolate any failure caused by
  // chunkserver.
  bool run_background_threads_;

  std::unique_ptr<IWALManager> wal_manager_;
  uint64_t trash_ttl_seconds_;  // 👈 新增成員變數來記住這個設定
  uint64_t lease_ttl_seconds_;
  TimeProvider time_provider_;

  CoroutineTimerQueue timer_queue_;
  ThreadPool rpc_thread_pool_{4};
  std::unique_ptr<CoWCoordinator> cow_coordinator_;
};

}  // namespace mini_fs

#endif