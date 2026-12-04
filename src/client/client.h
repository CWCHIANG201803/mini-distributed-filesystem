#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"
#include "network/client_communicator.h"
#include "network/push_data_stream.h"

namespace mini_fs {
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
  bool AllocateChunk(const std::string& filename, int32_t chunk_index,
                     std::string& out_chunk_handle, std::string& primary_ip,
                     std::vector<std::string>& secondary_ips);
  bool DeleteFile(const std::string& filename);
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
  ::grpc::Status Snapshot(const std::string& source_path,
                          const std::string& target_path);

 private:
  std::unique_ptr<ClientMasterCommunicator> master_comm_;
  std::unique_ptr<ClientChunkServerCommunicator> cs_comm_;
  std::string clientAddress_;
  std::map<std::string, std::pair<std::string, std::vector<std::string>>>
      chunk_handle_replica_map_;
  int retry_delay_ms_;
};
}  // namespace mini_fs
