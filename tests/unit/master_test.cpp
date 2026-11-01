#include "master/master.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "master/iwal_manager.h"
#include "mocks/mock_master_communicators.h"
#include "network/i_master_communicator.h"
#include "utils/logger.h"

/*
 * ============================================================================
 * DEVELOPER NOTE: Google Test and the "Friendship Inheritance Trap"
 * ============================================================================
 *
 * Context:
 * We use the `friend class MasterServiceTest;` declaration in our production
 * classes (e.g., `Master`) to allow our test fixture to inspect internal state
 * and trigger private methods (White-box testing) without breaking
encapsulation.
 *
 * The Trap (Why direct access fails inside TEST_F):
 * You might encounter a compilation error ("is a private member") when trying
 * to access a private variable directly inside a `TEST_F` block, even though
 * the fixture is explicitly declared as a friend.
 * * Why does this happen?
 * Under the hood, the Google Test macro `TEST_F(FixtureName, TestName)`
 * generates a BRAND NEW subclass that inherits from your fixture.
 * By C++ standard rules: **Friendship is NOT inherited.** * Therefore, the
dynamically generated test subclass is NOT a friend of the
 * target class and has no direct access to its private members.
 *
 * 1. When `friend` direct access WORKS:
 * Inside `SetUp()`, `TearDown()`, or custom helper methods defined directly
 * inside the `MasterServiceTest` fixture class. The fixture itself is the
 * true friend.
 *
 * 2. The Solution for TEST_F (The Proxy Method Pattern):
 * To access private members inside a `TEST_F` block, wrap the access in a
 * `protected` proxy method inside the fixture:
 * * class MasterServiceTest : public ::testing::Test {
 * protected:
 * // Proxy method exposing a reference to a private member
 * auto& GetServerInfoMap() { return master_.chunk_server_info_; }
 * * // Proxy method triggering a private function
 * void TriggerSweepOnce() { master_.SweepOnce(); }
 * };
 * * Inside `TEST_F`, call `GetServerInfoMap()` or `TriggerSweepOnce()`.
 * The test subclass inherits these protected methods, and the methods
 * themselves execute with the fixture's friend privileges.
 * ============================================================================
 */

/*
Developer Note: Why Wrap Test Classes in Namespaces?
Context:
When using the friend class pattern to test private members of a class
(e.g., Master), we often encounter an "ambiguous reference" compilation
error (e.g., reference to 'MasterServiceTest' is ambiguous).

Root Cause (The Namespace Collision Trap):

The Forward Declaration: In the production header file (master.h), class
MasterServiceTest; is forward-declared inside namespace mini_fs. To the
compiler, its fully qualified name is mini_fs::MasterServiceTest.

The Test Implementation: In the test file (master_test.cpp), defining class
MasterServiceTest without an explicit namespace block automatically places
it in the global namespace (::MasterServiceTest).

The Illusion of using namespace: Writing using namespace mini_fs; only
imports existing symbols into the current scope for convenience; it does not
place newly defined classes into the mini_fs namespace.

The Ambiguity: When the Google Test macro TEST_F(MasterServiceTest, ...)
expands, the compiler searches for the class name. It finds both the global
::MasterServiceTest (the one just defined) and the imported
mini_fs::MasterServiceTest (the forward declaration from the header). Unable
to decide which one to use, the compiler panics and throws an ambiguous
reference error.

The Solution:
Instead of using using namespace mini_fs;, explicitly wrap the entire test
fixture and all TEST_F cases inside a namespace mini_fs { ... } block.

Why is this a Best Practice in C++?

Precise Friend Mapping: It explicitly informs the compiler that the test
class being implemented is the exact same mini_fs::MasterServiceTest
declared as a friend in the header, successfully unlocking access to private
members.

Prevents Global Pollution: It keeps the global namespace clean, ensuring the
test code shares the exact same scoping and symbol resolution rules as the
production code.

Avoids ODR (One Definition Rule) Violations: In large-scale distributed
systems, keeping test helpers, fixtures, and mocks encapsulated within
specific (or anonymous) namespaces prevents the linker from confusing
identically named helper classes across different translation units (test
files).
*/

namespace mini_fs {
class MockWALManager : public IWALManager {
 public:
  MOCK_METHOD(bool, AppendLog, (const mini_fs::WALRecord& record), (override));
  MOCK_METHOD(std::vector<mini_fs::WALRecord>, ReplayLogs, (), (override));
};

class MasterServiceTest : public ::testing::Test {
 protected:
  std::chrono::steady_clock::time_point fake_now_;  // 🌟 時光機核心
  // Variables here will be freshly instantiated before each TEST_F runs,
  // ensuring complete isolation between test cases.
  ::testing::NiceMock<MockWALManager>* mock_wal_;

  ::testing::NiceMock<MockMasterChunkServerCommunicator>* mock_comm_;
  Master master_;
  grpc::ServerContext context_;
  mini_fs::CreateFileRequest request_;
  mini_fs::CreateFileReply reply_;

  // Use constructor to change state
  // Why? Under the context of testing, confirming existance of chunkserver
  // distracts the purpose of testing.
  MasterServiceTest()
      : mock_wal_(new ::testing::NiceMock<MockWALManager>()),
        mock_comm_(
            new ::testing::NiceMock<MockMasterChunkServerCommunicator>()),
        master_(std::unique_ptr<MockWALManager>(mock_wal_),
                std::unique_ptr<MockMasterChunkServerCommunicator>(mock_comm_),
                false, mini_fs::constants::master::TRASH_TTL_SECONDS,
                mini_fs::constants::master::LEASE_TTL_SECONDS,
                [this]() { return fake_now_; }) {}
  void FastForwardTime(std::chrono::seconds sec) { fake_now_ += sec; }

  // why do we need this?
  static void SetUpTestSuite() {
    Logger::enable_info = false;
    Logger::enable_error = false;
    Logger::enable_warn = false;
  }

  static void TearDownTestSuite() {
    Logger::enable_info = true;
    Logger::enable_error = true;
    Logger::enable_warn = true;
  }

  // SetUp() runs automatically before each TEST_F
  void SetUp() override {
    // Set default request parameters
    request_.set_filename("/client/data.txt");

    // 🌟 3. 消除警告並修復 Bug：設定 Mock 的預設行為
    using ::testing::_;
    using ::testing::Invoke;
    using ::testing::Return;

    // 預設 ReplayLogs 回傳空的 vector (消除第一個 Warning)
    ON_CALL(*mock_wal_, ReplayLogs())
        .WillByDefault(Return(std::vector<mini_fs::WALRecord>{}));

    // 預設 AppendLog 永遠成功！(修復 CreateFile 失敗的元凶)
    ON_CALL(*mock_wal_, AppendLog(_)).WillByDefault(Return(true));

    ON_CALL(*mock_comm_, GrantLease(_, _, _, _))
        .WillByDefault([](grpc::ClientContext* context,
                          const std::string& target_ip,
                          const mini_fs::GrantLeaseRequest& request,
                          mini_fs::GrantLeaseReply* reply) {
          reply->set_success(true);  // 模擬 ChunkServer 答應了
          return grpc::Status::OK;
        });
  }

  void SetupDeadServersForChunk(const std::string& file_name,
                                const std::string& chunk_handle) {
    // 1. 把 chunk handle 塞給檔案
    MetadataNode* node = master_.namespace_manager_.FindNode(file_name);
    if (node) {
      node->chunk_handles.push_back(chunk_handle);
    }

    // 2. 竄改副本名單
    master_.chunk_handler_replica_map_[chunk_handle] = {
        "192.168.1.101:50052", "192.168.1.102:50052", "192.168.1.103:50052"};

    // 3. 假裝這三台機器都死了
    master_.chunk_server_info_["192.168.1.101:50052"].state = ServerState::DEAD;
    master_.chunk_server_info_["192.168.1.102:50052"].state = ServerState::DEAD;
    master_.chunk_server_info_["192.168.1.103:50052"].state = ServerState::DEAD;
  }

  // Helper function to simulate ChunkServers sending heartbeats
  void RegisterFakeChunkServers(int count) {
    for (int i = 1; i <= count; ++i) {
      grpc::ServerContext hb_context;
      mini_fs::HeartbeatRequest hb_req;
      mini_fs::HeartbeatReply hb_reply;
      hb_req.set_chunkserver_id("192.168.0." + std::to_string(100 + i) +
                                ":50051");
      master_.SendHeartbeat(&hb_context, &hb_req, &hb_reply);
    }
  }

  void CreateFakeFile(const std::string& file_name) {
    mini_fs::CreateFileRequest create_req;
    create_req.set_filename(file_name);
    mini_fs::CreateFileReply create_rep;
    ::grpc::ServerContext create_context;
    master_.CreateFile(&create_context, &create_req, &create_rep);
  }

  std::unordered_map<std::string, ChunkServerInfo>& GetServerInfoMap() {
    return master_.chunk_server_info_;
  }

  void TriggerSweepOnce() { master_.SweepOnce(); }
};

// ===================================================================
// Test: Heartbeat message can be processed successfully
// ===================================================================
TEST_F(MasterServiceTest, ProcessHeartbeatSuccessfully) {
  // Arrange: Prepare local variables specifically for the Heartbeat RPC
  // Note: We use local variables here because the fixture's variables
  // are for CreateFile.
  grpc::ServerContext context;
  mini_fs::HeartbeatRequest request;
  mini_fs::HeartbeatReply reply;

  request.set_chunkserver_id("192.168.0.1:50051");

  // Act: Call the SendHeartbeat RPC on the shared, clean master_ instance
  ::grpc::Status status = master_.SendHeartbeat(&context, &request, &reply);

  // Assert: Network status should be OK and business logic should return
  // success
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
}

// ===================================================================
// Test: Single Responsibility - Fail when no ChunkServers are available
// ===================================================================
TEST_F(MasterServiceTest, CreateFile_FailsWhenNoChunkServers) {
  // Act: Call CreateFile without registering any ChunkServers
  grpc::Status status = master_.CreateFile(&context_, &request_, &reply_);

  // Assert: Network is OK, but business logic should fail
  EXPECT_TRUE(status.ok());
  EXPECT_FALSE(reply_.success());
}

// ===================================================================
// Test: Single Responsibility - Succeed when enough ChunkServers exist
// ===================================================================
TEST_F(MasterServiceTest, CreateFile_SucceedsWithEnoughChunkServers) {
  // Arrange: Register 3 fake ChunkServers
  RegisterFakeChunkServers(3);

  // Act (The fake client sends the create file request)
  grpc::Status status = master_.CreateFile(&context_, &request_, &reply_);

  // Assert: Both network and business logic should succeed
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply_.success());
  EXPECT_EQ(reply_.replica_locations_size(), 3);
}

// ===================================================================
// Test: Single Responsibility - Verify Chunk Handle allocation logic
// ===================================================================
TEST_F(MasterServiceTest, CreateFile_AllocatesUniqueChunkHandles) {
  // Arrange
  RegisterFakeChunkServers(3);

  // Act 1: First creation (The fake client sends the create file request)
  master_.CreateFile(&context_, &request_, &reply_);
  EXPECT_EQ(reply_.chunk_handle(), "ch-1000");

  // Act 2: Second creation requires fresh Context and Reply objects
  grpc::ServerContext context2;
  mini_fs::CreateFileReply reply2;
  master_.CreateFile(&context2, &request_, &reply2);

  // Assert: Verify the atomic counter incremented correctly
  EXPECT_EQ(reply2.chunk_handle(), "ch-1001");
}

TEST_F(MasterServiceTest, GetChunkLocationSuccess) {
  // [Arrange]

  RegisterFakeChunkServers(3);
  // 1. 為了讓 Master 能查到資料，你必須先在它的肚子裡塞點東西。
  // 最簡單的做法：直接呼叫 CreateFile 建立一個測試檔案。
  mini_fs::CreateFileRequest create_req;
  create_req.set_filename("/test_read.txt");
  create_req.set_chunkindex(0);
  mini_fs::CreateFileReply create_reply;
  grpc::ServerContext create_context;
  auto create_status =
      master_.CreateFile(&create_context, &create_req, &create_reply);

  ASSERT_TRUE(create_status.ok());
  ASSERT_TRUE(create_reply.success())
      << "Fail to CreateFile, it may be due to insufficient chunkservers.";

  // 記住建立時產生的 chunk_handle
  std::string expected_handle = create_reply.chunk_handle();

  // [Act]
  // 2. 現在來測試我們的目標：GetChunkLocation
  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/test_read.txt");
  req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply reply;
  grpc::ServerContext context;

  auto status = master_.GetChunkLocation(&context, &req, &reply);

  // [Assert]
  // 3. 驗證查表結果！
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(reply.chunk_handle(), expected_handle);
  EXPECT_GT(reply.secondary_locations_size(), 0);  // 確保有拿到至少一個 IP
}

TEST_F(MasterServiceTest, GetChunkLocationFileNotFound) {
  // [Arrange]
  // 什麼都不做，Master 裡面現在是空的。

  // [Act]
  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/ghost_file.txt");  // 隨便問一個不存在的檔名
  req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply reply;
  grpc::ServerContext context;

  auto status = master_.GetChunkLocation(&context, &req, &reply);

  // [Assert]
  // 驗證 Master 夠不夠聰明，會不會擋下這個錯誤
  EXPECT_FALSE(status.ok());
  // 建議在實作時回傳 NOT_FOUND，讓 Client 知道是檔案不存在
  EXPECT_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
}

TEST_F(MasterServiceTest, GetChunkLocationChunkIndexNotFound) {
  RegisterFakeChunkServers(3);
  // server should be enough!
  // 1. 為了讓 Master 能查到資料，你必須先在它的肚子裡塞點東西。
  // 最簡單的做法：直接呼叫 CreateFile 建立一個測試檔案。
  mini_fs::CreateFileRequest create_req;
  create_req.set_filename("/test_read.txt");
  create_req.set_chunkindex(0);
  mini_fs::CreateFileReply create_reply;
  grpc::ServerContext create_context;
  auto create_status =
      master_.CreateFile(&create_context, &create_req, &create_reply);

  ASSERT_TRUE(create_status.ok());
  ASSERT_TRUE(create_reply.success())
      << "Unable to create file, it may be due to the number of chunk server "
         "is less than 3";

  // 記住建立時產生的 chunk_handle
  std::string expected_handle = create_reply.chunk_handle();

  // [Act]
  // 2. 現在來測試我們的目標：GetChunkLocation
  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/test_read.txt");
  req.set_chunk_index(2);
  mini_fs::GetChunkLocationReply reply;
  grpc::ServerContext context;

  auto status = master_.GetChunkLocation(&context, &req, &reply);

  // [Assert]
  // Master should return out of range since the current chunk index is 0
  EXPECT_FALSE(status.ok());
  // User will know the error is due to incorrect chunk index
  EXPECT_EQ(status.error_code(), grpc::StatusCode::OUT_OF_RANGE);
}

TEST_F(MasterServiceTest, GetChunkLocation_GrantsNewLeaseSuccessfully) {
  // [Arrange]
  // 1. Register 3 alive ChunkServers via Heartbeat
  RegisterFakeChunkServers(3);

  // 2. Create a file (Assume it creates chunk index 0)
  CreateFakeFile("/docs/lease_test.txt");
  using ::testing::_;
  using ::testing::Invoke;
  EXPECT_CALL(*mock_comm_, GrantLease(_, _, _, _))
      .WillOnce([](grpc::ClientContext* context, const std::string& target_ip,
                   const mini_fs::GrantLeaseRequest& request,
                   mini_fs::GrantLeaseReply* reply) {
        reply->set_success(true);
        return grpc::Status::OK;
      });

  // [Act] Client requests chunk location for the first time
  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/docs/lease_test.txt");
  req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply rep;
  ::grpc::ServerContext context;

  ::grpc::Status status = master_.GetChunkLocation(&context, &req, &rep);

  // [Assert]
  EXPECT_TRUE(status.ok());
  EXPECT_FALSE(rep.chunk_handle().empty());

  // Verify Lease Assignment
  EXPECT_FALSE(rep.primary_location().empty());
  // Should have exactly 2 secondaries
  EXPECT_EQ(rep.secondary_locations_size(), 2);
}

TEST_F(MasterServiceTest, GetChunkLocation_ReusesExistingLease) {
  // [Arrange] Setup is similar to the first test
  // (Assume file is created and chunk is on 3 alive servers...)

  // [Arrange]
  // 1. Register 3 alive ChunkServers via Heartbeat
  RegisterFakeChunkServers(3);

  // 2. Create a file (Assume it creates chunk index 0)
  CreateFakeFile("/docs/lease_test.txt");

  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/docs/lease_test.txt");
  req.set_chunk_index(0);

  // Call it the FIRST time
  mini_fs::GetChunkLocationReply rep1;
  ::grpc::ServerContext context1;
  master_.GetChunkLocation(&context1, &req, &rep1);
  std::string first_primary = rep1.primary_location();

  // [Act] Call it a SECOND time immediately (well within 60 seconds)
  mini_fs::GetChunkLocationReply rep2;
  ::grpc::ServerContext context2;
  ::grpc::Status status = master_.GetChunkLocation(&context2, &req, &rep2);

  // [Assert] The master MUST return the exact same primary and secondaries
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(rep2.primary_location(), first_primary);
  EXPECT_EQ(rep2.secondary_locations_size(), rep1.secondary_locations_size());
}

TEST_F(MasterServiceTest, GetChunkLocation_FailsWhenAllServersDead) {
  // [Arrange]
  // File exists, BUT we simulate that NO chunk servers have sent heartbeats
  // recently, so their states are NOT 'ALIVE'.

  // (Assume file "/docs/dead_test.txt" is created, but servers are dead)
  CreateFakeFile("/docs/dead_test.txt");

  // padding node for fake chunk
  SetupDeadServersForChunk("/docs/dead_test.txt", "chunk-dead-999");

  mini_fs::GetChunkLocationRequest req;
  req.set_filename("/docs/dead_test.txt");
  req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply rep;
  ::grpc::ServerContext context;

  // [Act]
  ::grpc::Status status = master_.GetChunkLocation(&context, &req, &rep);

  // [Assert] Should return UNAVAILABLE
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::UNAVAILABLE);
  EXPECT_EQ(status.error_message(), "There is no server alive");
}

// ===================================================================
// Test: Background Sweeper State Transitions (Time Travel Test)
// ===================================================================
TEST_F(MasterServiceTest, SweeperLoop_TransitionsAndEvictsServers) {
  // [Arrange] 透過真實的 RPC 發送心跳，不再手動竄改 Map！
  grpc::ServerContext hb_ctx;
  mini_fs::HeartbeatRequest hb_req;
  mini_fs::HeartbeatReply hb_rep;
  hb_req.set_chunkserver_id("server-time-travel:50051");

  // T0: 伺服器上線
  master_.SendHeartbeat(&hb_ctx, &hb_req, &hb_rep);

  auto& server_info = GetServerInfoMap();
  EXPECT_EQ(server_info["server-time-travel:50051"].state, ServerState::ALIVE);

  // [Act 1] 啟動時光機：快轉 15 秒 (觸發 STALE 門檻 > 10s)
  FastForwardTime(std::chrono::seconds(15));
  TriggerSweepOnce();

  // [Assert 1]
  EXPECT_EQ(server_info["server-time-travel:50051"].state, ServerState::STALE);

  // [Act 2] 啟動時光機：再快轉 590 秒 (總計 605s，觸發 DEAD 門檻 > 600s)
  FastForwardTime(std::chrono::seconds(590));
  TriggerSweepOnce();

  // [Assert 2] 必須被無情剔除
  EXPECT_FALSE(server_info.count("server-time-travel:50051"));
}

TEST_F(MasterServiceTest, HeartbeatRenewsLeaseSuccessfully) {
  // [Arrange]
  RegisterFakeChunkServers(3);
  CreateFakeFile("/docs/renewal_test.txt");

  // 1. 取得 Chunk Location，促使 Master 指派 Primary
  mini_fs::GetChunkLocationRequest loc_req;
  loc_req.set_filename("/docs/renewal_test.txt");
  loc_req.set_chunk_index(0);
  mini_fs::GetChunkLocationReply loc_rep;
  ::grpc::ServerContext loc_ctx;

  // 確保 Mock 通訊器會答應 GrantLease
  using ::testing::_;
  EXPECT_CALL(*mock_comm_, GrantLease(_, _, _, _))
      .WillOnce([](grpc::ClientContext*, const std::string&,
                   const mini_fs::GrantLeaseRequest&,
                   mini_fs::GrantLeaseReply* reply) {
        reply->set_success(true);
        return grpc::Status::OK;
      });

  ::grpc::Status status =
      master_.GetChunkLocation(&loc_ctx, &loc_req, &loc_rep);
  ASSERT_TRUE(status.ok());

  std::string primary_ip = loc_rep.primary_location();
  std::string chunk_handle = loc_rep.chunk_handle();

  // [Act]
  // 2. 模擬該 Primary 發送帶有「續約請求」的 Heartbeat
  ::grpc::ServerContext hb_ctx;
  mini_fs::HeartbeatRequest hb_req;
  hb_req.set_chunkserver_id(primary_ip);  // 必須是剛剛被指派的 Primary
  hb_req.add_request_lease_extensions(chunk_handle);  // 夾帶續約請求

  mini_fs::HeartbeatReply hb_rep;
  status = master_.SendHeartbeat(&hb_ctx, &hb_req, &hb_rep);

  // [Assert]
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(hb_rep.success());

  // 驗證 Master 是否有把這個 chunk_handle 放入批准名單中！
  ASSERT_EQ(hb_rep.granted_lease_extensions_size(), 1);
  EXPECT_EQ(hb_rep.granted_lease_extensions(0), chunk_handle);
}
}  // namespace mini_fs
