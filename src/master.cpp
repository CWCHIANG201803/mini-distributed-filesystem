#include "master.h"
#include <thread>

Master::Master() : sweeper_thread_(&Master::SweeperLoop, this)
{
    // std::cout << "init the master" << std::endl;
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

            for (auto it = chunkServerInfo_.begin(); it != chunkServerInfo_.end();)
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
                }
                else
                {
                    it++;
                }
            }
        }
    }
}

::grpc::Status Master::SendHeartbeat(::grpc::ServerContext *context, const ::gfs::HeartbeatRequest *request, ::gfs::HeartbeatReply *response)
{

    std::unique_lock<std::shared_mutex> lock(mtx_);
    std::cout << "[Master] Get chunk server :" << request->chunkserver_id() << std::endl;

    auto it = chunkServerInfo_.find(request->chunkserver_id());
    if (it == chunkServerInfo_.end() || it->second.state != ServerState::DEAD)
    {
        chunkServerInfo_[request->chunkserver_id()] = ChunkServerInfo{ServerState::ALIVE, std::chrono::steady_clock::now()};
    }

    response->set_success(true);
    return ::grpc::Status::OK;
}

::grpc::Status Master::CreateFile(grpc::ServerContext *context, const gfs::CreateFileRequest *request, gfs::CreateFileReply *response)
{
    std::string fileName = request->filename();
    MetadataNode *newNode = namespace_manager_.CreateNode(fileName, NodeType::FILE);
    if (!newNode)
    {
        response->set_success(false);
        return ::grpc::Status::OK;
    }

    // Pick out servers alive
    std::vector<std::string> aliveServers;
    {
        std::unique_lock<std::shared_mutex> lock(mtx_);
        for (auto &[id, serverInfo] : chunkServerInfo_)
        {
            if (serverInfo.state == ServerState::ALIVE)
                aliveServers.push_back(id);
        }
    }

    // confirm if the alive server is enough
    if (aliveServers.size() < 3)
    {
        std::cout << "[Master] Warning: The available ChunkServer is not enough (" << aliveServers.size() << "/3)" << std::endl;
        response->set_success(false);
        return ::grpc::Status::OK;
    }

    // generate the globally unique id for the chunk.
    uint64_t handle = nextChunkHandle_.fetch_add(1);
    std::string handleStr = "ch-" + std::to_string(handle);

    newNode->chunk_handles.push_back(handleStr);

    // setup response
    response->set_success(true);
    response->set_chunk_handle(handleStr);

    for (int idx = 0; idx < aliveServers.size(); ++idx)
    {
        response->add_replica_locations(aliveServers[idx]);
    }
    std::cout << "[Master] The flie " << fileName << " has been successfully created, allocated Chunk: " << handleStr << std::endl;
    return ::grpc::Status::OK;
}