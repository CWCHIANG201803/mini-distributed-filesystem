#include <iostream>
#include "client.h"
#include <grpcpp/grpcpp.h>
#include "logger.h"

int main(int argc, char *argv[])
{
    if (argc != 2)
    {
        LOG_ERROR("Usage: ./client <master_ip>");
        LOG_ERROR("Example: ./client master:50051");
        return -1;
    }

    std::string masterAddr = argv[1]; // like master:50051
    auto channel = grpc::CreateChannel(masterAddr, grpc::InsecureChannelCredentials());
    Client client(channel, "Client-VIP");

    return 0;
}