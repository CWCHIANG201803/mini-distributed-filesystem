#include "namespace_manager.h"
#include <sstream>

NamespaceManager::NamespaceManager()
{
    root_ = std::make_unique<MetadataNode>();
    root_->type = NodeType::DIRECTORY;
}

std::vector<std::string> NamespaceManager::SplitPath(const std::string &path)
{
    std::vector<std::string> parts;
    std::stringstream ss(path);
    std::string item;
    while (std::getline(ss, item, '/'))
    {
        if (!item.empty())
        {
            parts.push_back(item);
        }
    }
    return parts;
}

MetadataNode *NamespaceManager::FindNode(const std::string &path)
{
    std::shared_lock<std::shared_mutex> lock(tree_mtx_);
    std::vector<std::string> tokens = SplitPath(path);

    MetadataNode *curNode = root_.get();
    int n = tokens.size();
    for (int idx = 0; idx < n; ++idx)
    {
        std::string token = tokens[idx];
        if (!curNode->children.count(token))
            return nullptr;

        curNode = curNode->children.at(token).get();
    }

    return curNode;
}

MetadataNode *NamespaceManager::CreateNode(const std::string &path, NodeType type)
{
    std::unique_lock<std::shared_mutex> lock(tree_mtx_);
    std::vector<std::string> tokens = SplitPath(path);

    MetadataNode *curNode = root_.get();
    int n = tokens.size();
    for (int idx = 0; idx < n; ++idx)
    {
        std::string token = tokens[idx];
        if (!curNode->children.count(token))
        {
            curNode->children.insert({token, std::make_unique<MetadataNode>()});
            curNode->children.at(token)->type = (idx == n - 1) ? type : NodeType::DIRECTORY;
        }
        curNode = curNode->children.at(token).get();
    }

    return curNode;
}