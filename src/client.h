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

class GrpcClientMasterCommunicator : public ClientMasterCommunicator {
 public:
  explicit GrpcClientMasterCommunicator(std::shared_ptr<grpc::Channel> channel)
      : stub_(mini_fs::MasterService::NewStub(channel)) {}

  grpc::Status CreateFile(grpc::ClientContext* context,
                          const mini_fs::CreateFileRequest& request,
                          mini_fs::CreateFileReply* reply) override {
    return stub_->CreateFile(context, request, reply);
  }

  grpc::Status GetChunkLocation(
      grpc::ClientContext* context,
      const mini_fs::GetChunkLocationRequest& request,
      mini_fs::GetChunkLocationReply* reply) override {
    return stub_->GetChunkLocation(context, request, reply);
  }

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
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

/**
 * 📝 ARCHITECTURAL NOTE: Dynamic gRPC Connection Pooling for ChunkServers
 * * [The Challenge]
 * Unlike the Master node communicator, where the IP address is static and known
 * at initialization (allowing for pure dependency injection of a single gRPC
 * Channel), ChunkServer IPs are discovered dynamically at runtime. The Client
 * only learns a ChunkServer's IP *after* querying the Master for chunk
 * locations. Thus, we cannot inject a pre-built Channel into this
 * communicator's constructor.
 * * [Naive Approach vs. Bottleneck]
 * A naive solution is to invoke `grpc::CreateChannel(ip)` inside every RPC
 * method. However, creating a gRPC channel is an extremely expensive operation
 * involving TCP 3-way handshakes and HTTP/2 connection setups. Doing this
 * per-RPC would severely degrade the system's I/O throughput.
 * * [The Optimized Solution: Thread-Safe Stub Caching]
 * To achieve industrial-grade performance while supporting dynamic endpoint
 * discovery, this class implements an internal Connection Pool (Stub Cache):
 * 1. Lazy Initialization: A Channel/Stub is only created the first time a
 * specific ChunkServer IP is encountered.
 * 2. Caching: The generated Stub is stored in an `std::unordered_map`.
 * 3. Concurrency Control: The cache is protected by a `std::mutex` to ensure
 * thread-safe access when multiple client threads are reading/writing
 * concurrently.
 * 4. Zero-Latency Reuse: Subsequent RPCs to the same ChunkServer directly reuse
 * the cached Stub, eliminating connection overhead.
 */

class GrpcClientChunkServerCommunicator : public ClientChunkServerCommunicator {
 public:
  GrpcClientChunkServerCommunicator() = default;

  grpc::Status ReadChunk(const std::string& ip, grpc::ClientContext* context,
                         const mini_fs::ReadChunkRequest& request,
                         mini_fs::ReadChunkReply* reply) override {
    return GetOrCreateStub(ip)->ReadChunk(context, request, reply);
  }

  grpc::Status WriteChunk(const std::string& ip, grpc::ClientContext* context,
                          const mini_fs::WriteChunkRequest& request,
                          mini_fs::WriteChunkReply* reply) override {
    return GetOrCreateStub(ip)->WriteChunk(context, request, reply);
  }

  grpc::Status PushData(const std::string& ip, grpc::ClientContext* context,
                        const mini_fs::PushDataRequest& request,
                        mini_fs::PushDataReply* reply) override {
    // 1. 打開一條通往目標 ChunkServer 的水管 (Writer)
    std::unique_ptr<grpc::ClientWriter<mini_fs::PushDataRequest>> writer(
        GetOrCreateStub(ip)->PushData(context, reply));

    // 2. 把整包 Request 塞進水管裡
    if (!writer->Write(request)) {
      // 如果 Write 失敗，代表網路連線中斷
      return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          "Stream connection broken");
    }

    // 3. 告訴 Server：我的資料傳完了！(這會讓 Server 的 reader->Read()
    // 迴圈結束)
    writer->WritesDone();

    // 4. 等待 Server 回傳最終的 OK 或 Error
    return writer->Finish();
  }

 private:
  std::shared_ptr<mini_fs::ChunkServerService::Stub> GetOrCreateStub(
      const std::string& ip) {
    std::lock_guard<std::mutex> lock(mu_);

    auto it = stub_cache_.find(ip);
    if (it != stub_cache_.end()) {
      return it->second;
    }

    auto channel = grpc::CreateChannel(ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);

    std::shared_ptr<mini_fs::ChunkServerService::Stub> shared_stub =
        std::move(stub);
    stub_cache_[ip] = shared_stub;

    return shared_stub;
  }

  std::mutex mu_;
  std::unordered_map<std::string,
                     std::shared_ptr<mini_fs::ChunkServerService::Stub>>
      stub_cache_;
};

class Client {
 public:
  /**
   * WHY DO WE NEED 'explicit' HERE FOR A MULTI-PARAMETER CONSTRUCTOR?
   * * * 1. The Default Argument Trap (Implicit Single-Argument Constructor):
   * Although this constructor takes three parameters, the 2nd and 3rd ones have
   * default values. This means it can be invoked with a SINGLE argument:
   * 'Client(channel)'. Without 'explicit', C++ treats this as an implicit
   * conversion rule from 'std::shared_ptr<grpc::Channel>' to 'Client'.
   * * * 2. Preventing Silent Bugs:
   * If a function strictly expects a 'Client' object, but you accidentally pass
   * a 'std::shared_ptr<grpc::Channel>', the compiler will silently create a
   * temporary 'Client' instance on the fly instead of throwing a compilation
   * error. This hidden behavior can cause severe logical bugs and resource
   * leaks in distributed systems.
   * * * 3. Modern C++ Impact on List Initialization:
   * Since C++11, enforcing 'explicit' on constructors with default arguments
   * also restricts copy-list-initialization (e.g., 'Client c = {channel};'). It
   * ensures that 'Client' objects are always constructed intentionally and
   * transparently through direct initialization (e.g., 'Client c{channel};' or
   * 'Client c(channel);').
   */
  explicit Client(std::unique_ptr<ClientMasterCommunicator> master_comm,
                  std::unique_ptr<ClientChunkServerCommunicator> cs_comm,
                  const std::string& clientAddress = "",
                  int retry_delay_ms = 3000);
  bool CreateFile(const std::string& fileName);

  std::string GetChunkHandle(const std::string& file_name) const {
    return chunk_handle_replica_map_.at(file_name).first;
  }

  std::vector<std::string> GetReplicas(const std::string& file_name) const {
    return chunk_handle_replica_map_.at(file_name).second;
  }
  bool GetChunkLocationFromMaster(const std::string& filename,
                                  int32_t chunk_index,
                                  std::string& out_chunk_handle,
                                  std::string& primary_ip,
                                  std::vector<std::string>& secondary_ips);

  bool FetchDataFromChunkServer(const std::string& chunkserver_ip,
                                const std::string& handle, int offset,
                                int length, std::string& out_data);

  bool InternalPushData(const std::string& ip, const std::string& chunk_handle,
                        const std::string& data_id, const std::string& data,
                        const std::vector<std::string>& downstream_replicas);

  bool InternalSendWriteCommand(
      const std::string& primary_ip, const std::string& chunk_handle,
      const std::string& data_id,  // token
      size_t offset,
      const std::vector<std::string>& secondary_ips);  // list of secondaries

  ::grpc::Status WriteFile(const std::string& file_name,
                           const std::string& data, size_t offset);
  ::grpc::Status ReadFile(const std::string& file_name, int offset, int length,
                          std::string& out_data);

 private:
  std::unique_ptr<ClientMasterCommunicator> master_comm_;
  std::unique_ptr<ClientChunkServerCommunicator> cs_comm_;
  std::string clientAddress_;
  std::map<std::string, std::pair<std::string, std::vector<std::string>>>
      chunk_handle_replica_map_;
  int retry_delay_ms_;
};
}  // namespace mini_fs
