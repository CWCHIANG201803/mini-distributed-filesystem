#include <iostream>
#include "chunkserver.h"
#include <grpcpp/grpcpp.h>
#include "logger.h"
#include "local_file_system.h"

int main()
{
    auto realFS = std::make_shared<LocalFileSystem>();
    auto channel = grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials());
    ChunkServer chunkServer(channel, "", realFS);

    chunkServer.Start();

    LOG_INFO("chunk server main");
    return 0;
}