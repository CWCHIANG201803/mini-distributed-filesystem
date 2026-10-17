#pragma once
#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <mutex>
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

 private:
  MetadataNode* FindNodeInternal(const std::string& path);
  std::unique_ptr<MetadataNode> root_;
  std::shared_mutex tree_mtx_;

  std::vector<std::string> SplitPath(const std::string& path);
};
}  // namespace mini_fs
