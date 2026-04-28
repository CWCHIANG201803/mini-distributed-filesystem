#pragma once
#include "file_system.h"

class LocalFileSystem : public IFileSystem
{
public:
    bool WriteFile(const std::string &path, int offset, const std::string &data) override;
};