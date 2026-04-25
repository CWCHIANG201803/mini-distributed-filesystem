#include <iostream>
#include "chunkserver.h"
#include <grpcpp/grpcpp.h>

int main()
{
    auto channel = grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials());
    ChunkServer chunkServer(channel);

    chunkServer.Start();

    std::cout << "chunk server main" << std::endl;
    return 0;
}