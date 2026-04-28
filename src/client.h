#include <grpcpp/grpcpp.h>
#include "gfs.grpc.pb.h"
#include <memory>

class Client
{
public:
    Client(std::shared_ptr<grpc::Channel> channel, std::string clientAddress = "");
    bool CreateFile(const std::string &fileName);

private:
    std::unique_ptr<gfs::MasterService::Stub> stub_;
    std::string clientAddress_;
};