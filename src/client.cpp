#include "client.h"
#include <thread>

Client::Client(std::shared_ptr<grpc::Channel> channel, std::string clientAddress) : stub_(gfs::MasterService::NewStub(channel)), clientAddress_(clientAddress)
{
    std::cout << "[Client] Init the client " << clientAddress_ << std::endl;
}

bool Client::CreateFile(const std::string &fileName)
{
    int retries = 5;
    while (retries >= 0)
    {
        ::grpc::ClientContext context;
        gfs::CreateFileRequest req;
        req.set_filename(fileName);

        gfs::CreateFileReply rep;
        ::grpc::Status status = stub_->CreateFile(&context, req, &rep);

        // 1. First check if "network/RPC communication" succeeded
        if (!status.ok())
        {
            std::cout << "[Client] RPC network communication failed! Error code: "
                      << status.error_code() << ", msg: " << status.error_message() << std::endl;
        }
        // 2. If communication succeeded, then check if Master's "business logic" provided enough resources
        else if (!rep.success() || rep.chunk_handle().empty() || rep.replica_locations_size() == 0)
        {
            std::cout << "[Client] Master Reply：The chunk server is not enough, wait.." << std::endl;
        }
        // 3. Communication succeeded, and Master successfully allocated machines
        else
        {
            std::cout << "[Client] The file has been created successfully, the chunk handle is " << rep.chunk_handle() << std::endl;
            // ... (print IP and other success logic) ...
            return true;
        }

        retries--;
        std::this_thread::sleep_for(std::chrono::seconds(3));
    }
    return false;
}