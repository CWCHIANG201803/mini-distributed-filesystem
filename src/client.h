#include <grpcpp/grpcpp.h>

#include <memory>

#include "mini_fs.grpc.pb.h"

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
  explicit Client(std::shared_ptr<grpc::Channel> channel,
                  std::string clientAddress = "", int retry_delay_ms = 3000);
  bool CreateFile(const std::string& fileName);

  bool GetChunkLocationFromMaster(const std::string& filename,
                                  int32_t chunk_index,
                                  std::string& out_chunk_handle,
                                  std::vector<std::string>& out_replica_ips);

  bool FetchDataFromChunkServer(const std::string& chunkserver_ip,
                                const std::string& handle, int offset,
                                int length, std::string& out_data);

 private:
  std::unique_ptr<mini_fs::MasterService::Stub> stub_;
  std::string clientAddress_;
  int retry_delay_ms_;
};
}  // namespace mini_fs
