#include <iostream>
#include "chunkserver.h"
#include <grpcpp/grpcpp.h>
#include "logger.h"

int main()
{
    auto channel = grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials());
    ChunkServer chunkServer(channel);

    chunkServer.Start();

    LOG_INFO("chunk server main");
    return 0;
}