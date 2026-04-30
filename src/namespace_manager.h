#ifndef GFS_LITE_NAMESPACE_MANAGER_H_
#define GFS_LITE_NAMESPACE_MANAGER_H_

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

enum class NodeType { FILE, DIRECTORY };

struct MetadataNode {
  NodeType type;
  std::vector<std::string> chunk_handles;
  std::unordered_map<std::string, std::unique_ptr<MetadataNode>> children;
};

class NamespaceManager {
 public:
  NamespaceManager();

  // These methods are public for testing purposes.
  MetadataNode* CreateNode(const std::string& path, NodeType type);
  MetadataNode* FindNode(const std::string& path);

 private:
  std::unique_ptr<MetadataNode> root_;
  std::shared_mutex tree_mtx_;

  std::vector<std::string> SplitPath(const std::string& path);
};

#endif  // GFS_LITE_NAMESPACE_MANAGER_H_