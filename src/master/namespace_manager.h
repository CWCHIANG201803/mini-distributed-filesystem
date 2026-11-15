#pragma once
#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace mini_fs {

enum class NodeType { FILE, DIRECTORY };

struct MetadataNode {
  NodeType type;
  std::vector<std::string> chunk_handles;
  std::unordered_map<std::string, std::unique_ptr<MetadataNode>> children;
};

class NamespaceManager {
 public:
  NamespaceManager();

  // 這兩個現在是公開的，測試程式可以直接呼叫它們！
  MetadataNode* CreateNode(const std::string& path, NodeType type);
  MetadataNode* FindNode(const std::string& path);
  bool DeleteNode(const std::string& path, uint64_t timestamp);

  // 🆕 新增：背景清道夫專用的回收 API
  // 檢查垃圾佇列，若超過 TTL (Time-To-Live)，則徹底刪除節點並回傳其實體 Chunk
  // Handles
  std::vector<std::string> SweepTrash(uint64_t current_timestamp,
                                      uint64_t ttl_seconds);

  uint64_t GetNextTrashExpiryTime(uint64_t ttl_seconds);
  bool CreateSnapshot(const std::string& src_path,
                      const std::string& target_path,
                      std::vector<std::string>& out_copied_chunks);

  bool UpdateChunkHandle(const std::string& path, int chunk_index,
                         const std::string& new_handle);

 private:
  std::unique_ptr<MetadataNode> CloneNode(
      MetadataNode* src_node, std::vector<std::string>& out_copied_chunks);

  MetadataNode* FindNodeInternal(const std::string& path);
  std::unique_ptr<MetadataNode> root_;
  std::shared_mutex tree_mtx_;
  std::vector<std::string> SplitPath(const std::string& path);

  // 🆕 新增：追蹤已隱藏的檔案路徑與其刪除時間戳記
  // pair<full_hidden_path, deletion_timestamp>
  std::queue<std::pair<std::string, uint64_t>> trash_queue_;
};
}  // namespace mini_fs
