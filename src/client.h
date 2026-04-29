#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <memory>

class Client
{
public:
    Client(std::shared_ptr<grpc::Channel> channel, std::string clientAddress = "");
    bool CreateFile(const std::string &fileName);
    bool WriteChunk(const std::string &chunk_handle, const std::string &chunkserver_ip, int offset, const std::string &data);
    std::string getChunkHandle(const std::string &fileName)
    {
        return chunkHandleReplicaMap_[fileName].first;
    }
    std::vector<std::string> getReplicas(std::string fileName)
    {
        return chunkHandleReplicaMap_[fileName].second;
    }

private:
    std::unique_ptr<gfs::MasterService::Stub> stub_;
    std::string clientAddress_;
    std::map<std::string, std::pair<std::string, std::vector<std::string>>> chunkHandleReplicaMap_;
};