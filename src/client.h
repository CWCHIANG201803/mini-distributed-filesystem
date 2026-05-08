#ifndef GFS_LITE_CLIENT_H_
#define GFS_LITE_CLIENT_H_

#include <grpcpp/grpcpp.h>

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "gfs.grpc.pb.h"

class ClientChunkServerCommunicator {
 public:
  virtual ~ClientChunkServerCommunicator() = default;

  // 注意：我們把 chunkserver_ip 當作第一個參數傳進來！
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
};

// 2. 正式環境用的真實實作
class GrpcClientChunkServerCommunicator : public ClientChunkServerCommunicator {
 public:
  grpc::Status ReadChunk(const std::string& ip, grpc::ClientContext* context,
                         const mini_fs::ReadChunkRequest& request,
                         mini_fs::ReadChunkReply* reply) override {
    // 收到 IP 後，當場建立 Channel 和 Stub
    auto channel = grpc::CreateChannel(ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);
    return stub->ReadChunk(context, request, reply);
  }

  grpc::Status WriteChunk(const std::string& ip, grpc::ClientContext* context,
                          const mini_fs::WriteChunkRequest& request,
                          mini_fs::WriteChunkReply* reply) override {
    auto channel = grpc::CreateChannel(ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);
    return stub->WriteChunk(context, request, reply);
  }

  grpc::Status PushData(const std::string& ip, grpc::ClientContext* context,
                        const mini_fs::PushDataRequest& request,
                        mini_fs::PushDataReply* reply) override {
    auto channel = grpc::CreateChannel(ip, grpc::InsecureChannelCredentials());
    auto stub = mini_fs::ChunkServerService::NewStub(channel);
    return stub->PushData(context, request, reply);
  }
};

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

// 這是正式上線用的真實 gRPC 轉接器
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

namespace mini_fs {

class Client {
 public:
  explicit Client(std::unique_ptr<ClientMasterCommunicator> comm,
                  std::unique_ptr<ClientChunkServerCommunicator> cs_comm,
                  const std::string& client_address = "",
                  int retry_delay_ms = 3000);

  bool CreateFile(const std::string& file_name);

  bool InternalPushData(const std::string& ip, const std::string& chunk_handle,
                        const std::string& data_id, const std::string& data);

  bool InternalSendWriteCommand(
      const std::string& primary_ip, const std::string& chunk_handle,
      const std::string& data_id,  // token
      size_t offset,
      const std::vector<std::string>& secondary_ips);  // list of secondaries

  std::string GetChunkHandle(const std::string& file_name) const {
    return chunk_handle_replica_map_.at(file_name).first;
  }

  std::vector<std::string> GetReplicas(const std::string& file_name) const {
    return chunk_handle_replica_map_.at(file_name).second;
  }

  bool GetChunkLocationFromMaster(const std::string& file_name,
                                  int32_t chunk_index,
                                  std::string& out_chunk_handle,
                                  std::string& primary_ip,
                                  std::vector<std::string>& secondary_ips);
  bool FetchDataFromChunkServer(const std::string& chunkserver_ip,
                                const std::string& handle, int offset,
                                int length, std::string& out_data);

  ::grpc::Status WriteFile(const std::string& file_name,
                           const std::string& data, size_t offset);

  ::grpc::Status Read(const std::string& file_name, int offset, int length,
                      std::string& out_data);

 private:
  std::unique_ptr<ClientMasterCommunicator> master_comm_;
  std::unique_ptr<ClientChunkServerCommunicator> cs_comm_;
  std::string client_address_;
  std::map<std::string, std::pair<std::string, std::vector<std::string>>>
      chunk_handle_replica_map_;
  int retry_delay_ms_;
};
}  // namespace mini_fs

#endif  // GFS_LITE_CLIENT_H_