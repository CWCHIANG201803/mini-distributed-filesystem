#ifndef GFS_LITE_CLIENT_H_
#define GFS_LITE_CLIENT_H_

#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <memory>
#include <map>
#include <string>
#include <vector>

class Client
{
public:
    Client(std::shared_ptr<grpc::Channel> channel,
           const std::string &client_address = "");

    bool CreateFile(const std::string &file_name);

    bool WriteChunk(const std::string &chunk_handle,
                    const std::string &chunkserver_ip, int offset,
                    const std::string &data);

    std::string GetChunkHandle(const std::string &file_name) const
    {
        return chunk_handle_replica_map_.at(file_name).first;
    }

    std::vector<std::string> GetReplicas(const std::string &file_name) const
    {
        return chunk_handle_replica_map_.at(file_name).second;
    }

private:
    std::unique_ptr<gfs::MasterService::Stub> stub_;
    std::string client_address_;
    std::map<std::string, std::pair<std::string, std::vector<std::string>>>
        chunk_handle_replica_map_;
};

#endif // GFS_LITE_CLIENT_H_