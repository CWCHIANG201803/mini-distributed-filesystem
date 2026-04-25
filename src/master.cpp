#include "master.h"
#include <thread>

Master::Master() : sweeper_thread_(&Master::SweeperLoop, this)
{
    std::cout << "init the master" << std::endl;
    root_ = std::make_unique<MetadataNode>();
    root_->type = NodeType::DIRECTORY;
}

Master::~Master()
{
    is_running_ = false;
    if (sweeper_thread_.joinable())
    {
        sweeper_thread_.join();
    }
}

void Master::SweeperLoop()
{
    while (is_running_)
    {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        {
            std::unique_lock<std::shared_mutex> lock(mtx_);

            for (auto it = chunkServerInfo_.begin(); it != chunkServerInfo_.end(); it++)
            {
                auto &info = it->second;
                auto duration = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - info.last_heartbeat).count();

                // update server state to STALE if heartbeat msg is not sent more than 10 secs
                if (info.state == ServerState::ALIVE && duration >= 10)
                {
                    info.state = ServerState::STALE;
                }

                // remove server from the list if heartbeat msg is either not sent more than 600 secs or flagged as dead
                if ((info.state == ServerState::STALE && duration > 600) || info.state == ServerState::DEAD)
                {
                    // delete the dead server and move to the next legal target
                    it = chunkServerInfo_.erase(it);
                    continue;
                }
            }
        }
    }
}

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext *context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response)
{
    std::cout << "get chunk server :" << request->chunkserver_id() << std::endl;
    // the request comes from the chunk server
    {
        std::unique_lock<std::shared_mutex> lock(mtx_);
        chunkServerInfo_[request->chunkserver_id()] = ChunkServerInfo{ServerState::ALIVE, std::chrono::steady_clock::now()};
    }

    response->set_success(true);

    return ::grpc::Status::OK;
}
