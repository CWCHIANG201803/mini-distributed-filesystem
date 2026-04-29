#pragma once
#include "file_system.h"
#include <filesystem>

namespace fs = std::filesystem;

class LocalFileSystem : public IFileSystem
{
public:
    bool WriteFile(const std::string &path, int offset, const std::string &data) override;
    bool CopyFile(const fs::path &src, const fs::path &des);
    bool CreateNewFile(const fs::path &src, const fs::path &des);
};