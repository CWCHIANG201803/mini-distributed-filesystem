#pragma once

#include "i_client_communicator.h"

namespace mini_fs {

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

}  // namespace mini_fs