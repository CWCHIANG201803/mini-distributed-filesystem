/**
 * @file mini_fs_end_to_end_test.cpp
 * * 🪵 DEBUGGING LOG: THE WAL "GHOST STATE" STATE LEAKAGE TRAP
 * * [The Symptom]
 * During end-to-end integration testing, the client's RPC logs printed
 * identical secondary replica locations repeatedly (e.g., repeating the same
 * chunkserver IPs dozens of times). The issue persisted and even accumulated
 * worse over subsequent test runs, despite explicitly executing
 * `secondary_ips.clear()` on the client side before processing the gRPC
 * `GetChunkLocationReply`.
 * * [The Root Cause Analysis: Distributed State Leakage]
 * The vulnerability was caused by an uncleared Write-Ahead Log (WAL) on the
 * Master node, coupled with an append-only metadata mutation pattern in the
 * Master's memory:
 * * 1. Test Residue: Previous failed or completed test executions left a
 * physical log at `/tmp/gfs_master.log` populated with past `CreateFile`
 * transactions.
 * 2. Ghost Replay: At the beginning of a fresh test run, the newly instantiated
 * Master implicitly triggered `WALManager::ReplayLogs()`. It recovered up to
 * 11+ records from past lifetimes, reconstructing outdated file-to-chunk
 * metadata into memory.
 * 3. Metadata Multiplication: Because the file metadata structure inside Master
 * handled locations via append-only mechanisms (e.g., `push_back`), replaying
 * identical chunk transactions over multiple test runs caused the inner replica
 * vector to accumulate duplicated chunkserver endpoints on the Master server
 * itself.
 * 4. Illusion of Client Failure: When the client queried `GetChunkLocation`,
 * the Master serialized this heavily duplicated server list via Protobuf. The
 * client-side
 * `.clear()` was completely powerless because the pollution originated from the
 * remote server's memory, which was resurrected by the zombie WAL file on the
 * disk.
 * * [The Engineering Fix: Strict Hermetic Testing]
 * In distributed storage systems, state isolation is paramount. The issue was
 * resolved by enforcing hermetic test environment standards within the GTest
 * Fixture:
 * * - [Sanitization]: Explicitly removing the Master WAL
 * (`/tmp/gfs_master.log`) and purging the ChunkServer physical storage
 * directories (`/tmp/mini_fs_chunks`) inside both SetUp() and TearDown().
 * - [Verification]: Ensuring the Master node cleanly boots up with:
 * "Successfully recovered 0 records from WAL", providing a true tabula rasa
 * (blank slate) for predictable, deterministic integration control flows.
 */
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "chunkserver/chunkserver.h"
#include "client/client.h"
#include "fs/local_file_system.h"
#include "master/master.h"
#include "network/client_communicator.h"
#include "utils/logger.h"

namespace mini_fs {

// Create an integration test Fixture (corresponding to the preparation work in
// main)
class MiniFSEndToEndTest : public ::testing::Test {
 protected:
  // Store pointers to servers and services, ensuring they remain alive during
  // tests
  std::unique_ptr<Master> master_service_;
  std::unique_ptr<grpc::Server> master_server_;

  std::vector<std::unique_ptr<ChunkServer>> chunk_services_;
  std::vector<std::unique_ptr<grpc::Server>> chunk_servers_;
  std::string master_wal_path_;
  std::string chunk_storage_dir_;

  void CleanTestArtifacts() {
    std::error_code ec;
    std::filesystem::remove(master_wal_path_, ec);
    std::filesystem::remove_all(chunk_storage_dir_, ec);
  }

  void SetUp() override {
    Logger::enable_info = true;
    LOG_INFO("=== [End to end Test] Start the cluster ===");

    // 1. Start Master (corresponding to your RunMaster, but don't call Wait)
    // very important, or old history will rerun again to show odd result
    master_wal_path_ = "/tmp/mini_fs_master.log";
    chunk_storage_dir_ = "/tmp/mini_fs_chunks";
    CleanTestArtifacts();

    uint64_t trash_ttl_seconds = 2;
    uint64_t lease_ttl_seconds = 2;
    master_service_ = std::make_unique<Master>(
        master_wal_path_, std::make_unique<GrpcMasterChunkServerCommunicator>(),
        true, trash_ttl_seconds, lease_ttl_seconds);
    grpc::ServerBuilder master_builder;
    master_builder.AddListeningPort("127.0.0.1:50051",
                                    grpc::InsecureServerCredentials());
    master_builder.RegisterService(master_service_.get());
    master_server_ = master_builder.BuildAndStart();
    LOG_INFO("[System] Master Server listening on 127.0.0.1:50051");

    // 2. Start 3 ChunkServers (corresponding to your RunChunkServer loop)
    for (int i = 1; i <= 3; ++i) {
      std::string address = "127.0.0.1:5005" + std::to_string(1 + i);
      auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                         grpc::InsecureChannelCredentials());
      auto real_fs = std::make_shared<LocalFileSystem>();

      auto cs_service = std::make_unique<ChunkServer>(
          std::make_unique<GrpcChunkServerMasterCommunicator>(channel),
          std::make_unique<GrpcChunkServerPeerCommunicator>(channel), address,
          real_fs);

      grpc::ServerBuilder cs_builder;
      cs_builder.AddListeningPort(address, grpc::InsecureServerCredentials());
      cs_builder.RegisterService(cs_service.get());

      chunk_servers_.push_back(cs_builder.BuildAndStart());
      LOG_INFO("[System] ChunkServer listening on " << address);

      cs_service->Start();

      chunk_services_.push_back(std::move(cs_service));
    }

    // Wait a bit to let all ChunkServers have time to send Heartbeats to Master
    std::this_thread::sleep_for(std::chrono::seconds(2));
  }

  void TearDown() override {
    LOG_INFO("=== [Integration Test] Shutdown the cluster ===");

    std::filesystem::remove(master_wal_path_);
    // Gracefully shutdown all servers when the test ends
    for (auto& server : chunk_servers_) {
      server->Shutdown();
      server->Wait();
    }
    master_server_->Shutdown();
    master_server_->Wait();

    for (auto& cs : chunk_services_) {
      cs->Stop();
    }

    CleanTestArtifacts();
  }
};

// Ace test: This is your RunClient()!
TEST_F(MiniFSEndToEndTest, EndToEndFileCreationAndReadWrite) {
  // [Arrange] Create a Client
  auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                     grpc::InsecureChannelCredentials());
  Client client(std::make_unique<GrpcClientMasterCommunicator>(channel),
                std::make_unique<GrpcClientChunkServerCommunicator>(),
                "Integration-Client", 1000);

  std::string file_name = "/integration/c.txt";
  std::string chunk_handle;
  std::string write_data = "Hello, GFS Integration World!";
  std::string out_data;
  std::string primary_ip;
  std::vector<std::string> secondary_ips;

  // [Act & Assert]

  // 1. Create a file (Phase 1: Namespace node)
  bool create_success = client.CreateFile(file_name);
  ASSERT_TRUE(create_success) << "File creation failed!";

  // 2. 🌟 新增這段：Allocate Chunk (Phase 2: Space allocation)
  bool alloc_success = client.AllocateChunk(file_name, 0, chunk_handle,
                                            primary_ip, secondary_ips);
  ASSERT_TRUE(alloc_success) << "Failed to allocate chunk! Possibly Master "
                                "didn't receive enough Heartbeats";
  ASSERT_FALSE(primary_ip.empty())
      << "Master returned empty Primary IP during allocation!";

  // 3. Write data to the allocated chunk
  size_t offset = 0;
  ::grpc::Status status = client.WriteFile(file_name, write_data, offset);
  ASSERT_TRUE(status.ok()) << "Failed to write to ChunkServer!";

  // 4. (保持原本行為) 讀取之前，先去問 Master 這個檔案的第 0 個 Chunk 在哪裡
  bool get_loc_success = client.GetChunkLocationFromMaster(
      file_name, 0, chunk_handle, primary_ip, secondary_ips);
  ASSERT_TRUE(get_loc_success) << "Failed to get chunk location for reading!";

  // 5. Read data from the ChunkServer
  bool read_success = client.FetchDataFromChunkServer(
      primary_ip, chunk_handle, 0, write_data.length(), out_data);
  ASSERT_TRUE(read_success) << "Failed to read from ChunkServer!";

  // 6. Ultimate verification
  EXPECT_EQ(out_data, write_data);
  LOG_INFO(
      ">>> 🎉 Perfect! Passed the integration test! Read and written data are "
      "completely consistent!");
}

// ===================================================================
// Test: End-to-End Lazy Deletion and Physical Space Reclamation
// ===================================================================
TEST_F(MiniFSEndToEndTest, EndToEndLazyDeletionAndReclamation) {
  // [Arrange] Init the client
  auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                     grpc::InsecureChannelCredentials());
  Client client(std::make_unique<GrpcClientMasterCommunicator>(channel),
                std::make_unique<GrpcClientChunkServerCommunicator>(),
                "Integration-Client", 1000);

  std::string file_name = "/integration/lazy_trash.txt";
  std::string write_data = "This data will be garbage collected.";

  // 1. Client create and write the file
  bool create_success = client.CreateFile(file_name);
  ASSERT_TRUE(create_success) << "Failed to create file for deletion test.";

  // 2. 🌟 新增這段：Client allocate chunk (Phase 2)
  std::string chunk_handle;
  std::string primary_ip;
  std::vector<std::string> secondary_ips;
  bool alloc_success = client.AllocateChunk(file_name, 0, chunk_handle,
                                            primary_ip, secondary_ips);
  ASSERT_TRUE(alloc_success) << "Failed to allocate chunk for deletion test.";

  size_t offset = 0;
  ::grpc::Status status = client.WriteFile(file_name, write_data, offset);
  ASSERT_TRUE(status.ok()) << "Failed to write data to ChunkServers.";

  // 2. Acquired allocated chunk handle, and allocate the created file is
  // already in the disk
  bool get_loc = client.GetChunkLocationFromMaster(file_name, 0, chunk_handle,
                                                   primary_ip, secondary_ips);
  ASSERT_TRUE(get_loc);

  // The sandbox of ChunkServer is /tmp/mini_fs_chunks
  std::filesystem::path chunk_path =
      std::filesystem::path(chunk_storage_dir_) / chunk_handle;
  EXPECT_TRUE(std::filesystem::exists(chunk_path))
      << "Physical chunk file should exist before deletion.";

  // ==========================================
  // [Act] Activate Lazy Deletion
  // ==========================================
  LOG_INFO("[Test] Client initiates DeleteFile...");
  bool delete_success = client.DeleteFile(file_name);
  ASSERT_TRUE(delete_success) << "Client failed to send DeleteFile request.";

  // The file is just deleted, the master should not be able to find the
  // original path.
  bool get_loc_after = client.GetChunkLocationFromMaster(
      file_name, 0, chunk_handle, primary_ip, secondary_ips);
  EXPECT_FALSE(get_loc_after)
      << "File should be hidden immediately after deletion.";

  // ==========================================
  // [Wait] 等待分散式系統非同步協作 (Time Travel)
  // ==========================================
  // 我們等待 TTL 到期 + Sweeper 甦醒 + Heartbeat 交換的時間
  // 假設 TTL = 2s, Sweeper 週期 2s, Heartbeat 週期 5s，等 10 秒非常充裕
  LOG_INFO(
      "[Test] Waiting 10 seconds for TTL, Sweeper, and Heartbeat "
      "Piggybacking...");
  std::this_thread::sleep_for(std::chrono::seconds(10));

  // ==========================================
  // [Assert] 終極物理驗證 (The Ultimate Verification)
  // ==========================================
  LOG_INFO("[Test] Verifying physical disk space reclamation...");
  // 如果整個流程打通，這顆檔案應該已經被 LocalFileSystem 抹除
  EXPECT_FALSE(std::filesystem::exists(chunk_path))
      << "The physical chunk file " << chunk_handle
      << " STILL EXISTS on disk! Reclamation failed.";

  LOG_INFO("[Test] >>> 🎉 Lazy Deletion End-to-End Verification Passed!");
}

TEST_F(MiniFSEndToEndTest, EndToEndSnapshotCopyOnWrite) {
  auto channel = grpc::CreateChannel("127.0.0.1:50051",
                                     grpc::InsecureChannelCredentials());
  Client client(std::make_unique<GrpcClientMasterCommunicator>(channel),
                std::make_unique<GrpcClientChunkServerCommunicator>(),
                "Snapshot-E2E-Client", 500);

  const std::string src_file = "/snap_e2e/origin.txt";
  const std::string snap_file = "/snap_e2e/snapshot.txt";
  const std::string v1_data = "Initial Snapshot Content V1";
  const std::string v2_data = "Mutated Origin Content V2!!";

  // 1. 建立來源檔、配發 Chunk 並寫入初始資料（透過 WriteFile 觸發真實 Lease
  // 核發）
  ASSERT_TRUE(client.CreateFile(src_file));
  std::string orig_handle, primary_ip;
  std::vector<std::string> secondary_ips;
  ASSERT_TRUE(
      client.AllocateChunk(src_file, 0, orig_handle, primary_ip, secondary_ips))
      << "Failed to allocate chunk for source file.";

  ::grpc::Status write_v1_status = client.WriteFile(src_file, v1_data, 0);
  ASSERT_TRUE(write_v1_status.ok())
      << "Initial write failed: " << write_v1_status.error_message();

  // 2. 執行 Snapshot
  ::grpc::Status snap_status = client.Snapshot(src_file, snap_file);
  ASSERT_TRUE(snap_status.ok())
      << "Snapshot RPC failed: " << snap_status.error_message();
  // 3. 立即對原檔寫入新資料
  //    預期走完整控制面與資料面：
  //    攔截 SnapshotPending -> 協程等待舊 Lease (2s) 過期 ->
  //    Fan-Out CloneChunk 至 3 台 ChunkServer -> 3 台 ReportCloneComplete ->
  //    Master 切換原檔至新 Chunk Handle 並放行寫入
  ::grpc::Status write_v2_status = client.WriteFile(src_file, v2_data, 0);
  ASSERT_TRUE(write_v2_status.ok()) << "Post-snapshot write (CoW) failed: "
                                    << write_v2_status.error_message();

  // 4. 驗證 Metadata 隔離：原檔指向新 Handle，快照檔保留舊 Handle
  std::string src_handle_after, snap_handle_after;
  ASSERT_TRUE(client.GetChunkLocationFromMaster(src_file, 0, src_handle_after,
                                                primary_ip, secondary_ips));
  ASSERT_TRUE(client.GetChunkLocationFromMaster(snap_file, 0, snap_handle_after,
                                                primary_ip, secondary_ips));
  EXPECT_NE(src_handle_after, orig_handle)
      << "Source file should point to a newly cloned chunk handle after CoW.";
  EXPECT_EQ(snap_handle_after, orig_handle)
      << "Snapshot file should still reference the original chunk handle.";

  // 5. 驗證實際位元組內容完全隔離且無損毀
  std::string read_src_data;
  std::string read_snap_data;
  ASSERT_TRUE(client.ReadFile(src_file, 0, v2_data.size(), read_src_data).ok())
      << "Failed to read mutated source file.";
  ASSERT_TRUE(
      client.ReadFile(snap_file, 0, v1_data.size(), read_snap_data).ok())
      << "Failed to read snapshot file.";

  EXPECT_EQ(read_src_data, v2_data);
  EXPECT_EQ(read_snap_data, v1_data);

  LOG_INFO(
      "[Test] >>> Snapshot CoW End-to-End Verification Passed! "
      "Origin="
      << src_handle_after << ", Snapshot=" << snap_handle_after);
}
}  // namespace mini_fs
