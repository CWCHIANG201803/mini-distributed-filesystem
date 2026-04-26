#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <unordered_map>
#include <shared_mutex>
#include <thread>
#include <chrono>
#include <atomic>
#include "namespace_manager.h"

enum class ServerState
{
    ALIVE,
    STALE,
    DEAD
};

struct ChunkServerInfo
{
    ServerState state;
    std::chrono::steady_clock::time_point last_heartbeat;
    // 之後還可以放 capacity, used_space 等等
};

class Master : public gfs::MasterService::Service
{
public:
    Master();
    ~Master();
    ::grpc::Status SendHeartbeat(::grpc::ServerContext *context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response) override;
    ::grpc::Status CreateFile(grpc::ServerContext *context, const gfs::CreateFileRequest *request, gfs::CreateFileReply *response) override;

private:
    std::unordered_map<std::string, ChunkServerInfo> chunkServerInfo_;
    std::shared_mutex mtx_;
    std::atomic<bool> is_running_{true};

    std::thread sweeper_thread_;
    void SweeperLoop();

    std::unique_ptr<MetadataNode> root_;
    std::shared_mutex tree_mtx_;

    NamespaceManager namespace_manager_;

    std::atomic<uint64_t> nextChunkHandle_{1000};
};