#ifndef GFS_LITE_CLIENT_H_
#define GFS_LITE_CLIENT_H_

#include <grpcpp/grpcpp.h>

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "gfs.grpc.pb.h"

class Client {
 public:
  explicit Client(std::shared_ptr<grpc::Channel> channel,
                  const std::string& client_address = "",
                  int retry_delay_ms = 3000);

  bool CreateFile(const std::string& file_name);

  bool WriteChunk(const std::string& chunk_handle,
                  const std::string& chunkserver_ip, int offset,
                  const std::string& data);

  std::string GetChunkHandle(const std::string& file_name) const {
    return chunk_handle_replica_map_.at(file_name).first;
  }

  std::vector<std::string> GetReplicas(const std::string& file_name) const {
    return chunk_handle_replica_map_.at(file_name).second;
  }

  bool GetChunkLocationFromMaster(const std::string& filename,
                                  int32_t chunk_index,
                                  std::string& out_chunk_handle,
                                  std::vector<std::string>& out_replica_ips);

  bool FetchDataFromChunkServer(const std::string& chunkserver_ip,
                                const std::string& handle, int offset,
                                int length, std::string& out_data);

 private:
  std::unique_ptr<gfs::MasterService::Stub> stub_;
  std::string client_address_;
  std::map<std::string, std::pair<std::string, std::vector<std::string>>>
      chunk_handle_replica_map_;
  int retry_delay_ms_;
};

#endif  // GFS_LITE_CLIENT_H_