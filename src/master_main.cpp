#include <iostream>
#include "master.h"
#include <grpcpp/grpcpp.h>
#include "logger.h"

int main(int argc, char *argv[])
{
    std::string addr = argv[1];
    // a mechanism to confirm addr format is correct
    /*
    if (addr format is not correct){
         return 1;
    }
    */
    // 1. Define the IP and Port to listen on (0.0.0.0 means listen on all network cards)
    std::string server_address(addr);

    // 2. Instantiate our Master service
    Master master_service;

    // 3. Use grpc::ServerBuilder to set up the service
    grpc::ServerBuilder builder;

    // Open listening port (use Insecure credentials for test environment)
    builder.AddListeningPort("0.0.0.0:50051", grpc::InsecureServerCredentials());

    // Register our Master into it
    builder.RegisterService(&master_service);

    // 4. Actually start the Server
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    LOG_INFO("Master server listening on " << server_address);

    // 5. Keep the main thread waiting here until Server is manually shut down
    server->Wait();

    return 0;
}