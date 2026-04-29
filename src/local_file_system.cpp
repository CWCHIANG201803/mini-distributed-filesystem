#include "local_file_system.h"

#include <fstream>
#include "logger.h"

bool LocalFileSystem::CreateNewFile(const fs::path &src, const fs::path &des)
{

    LOG_INFO("Create a new file " << src.filename() << " in the directory " << des.parent_path());
    std::ofstream createFile(des, std::ios::out | std::ios::binary);
    if (!createFile)
    {
        LOG_ERROR("Unable to create the file " << des);
        return false;
    }
    return true;
}

bool LocalFileSystem::CopyFile(const fs::path &src, const fs::path &des)
{
    if (!fs::exists(src))
    {
        LOG_ERROR("The source path " << src << " does not exist!");
        return false;
    }

    if (!fs::exists(des.parent_path()))
    {
        LOG_INFO("The dest dir path " << des.parent_path() << " does not exist!");
        if (!fs::create_directories(des.parent_path()))
        {
            LOG_INFO("Unable to create the dir " << des.parent_path());
            return false;
        }
    }

    std::error_code ec;
    fs::copy_file(src, des, fs::copy_options::skip_existing, ec);
    if (ec)
    {
        LOG_ERROR("Fail to copy file " << ec.message());
        return false;
    }

    return true;
}

bool LocalFileSystem::WriteFile(const std::string &path, int offset, const std::string &data)
{
    // path 應該是完整的儲存路徑，例如 "/tmp/gfs_chunks/chunk-1001"
    fs::path des = fs::path(path);
    fs::path parent_dir = des.parent_path();

    // 1. 安全地建立目錄 (解決陷阱一)
    if (!fs::exists(parent_dir))
    {
        std::error_code ec;
        if (!fs::create_directories(parent_dir, ec))
        {
            LOG_ERROR("Unable to create the directory " << parent_dir << ", reason: " << ec.message());
            return false;
        }
    }

    // 2. 如果檔案不存在，建立一個空檔案 (只傳入 des 即可)
    if (!fs::exists(des))
    {
        LOG_INFO("Create a new file " << des.filename() << " in the directory " << parent_dir);
        std::ofstream createFile(des, std::ios::out | std::ios::binary);
        if (!createFile)
        {
            LOG_ERROR("Unable to create the file " << des);
            return false;
        }
        createFile.close(); // 建完空檔案記得先關掉，讓後面的 fstream 接手
    }

    // 3. 打開檔案，定位 offset，寫入「透過網路傳來的 data」(解決陷阱二與三)
    std::fstream file(des, std::ios::in | std::ios::out | std::ios::binary);
    if (!file.is_open())
    {
        LOG_ERROR("Unable to open file for writing: " << des);
        return false;
    }

    file.seekp(offset, std::ios::beg);
    file.write(data.data(), data.size());

    if (!file.good())
    {
        LOG_ERROR("Error occurred while writing data to " << des);
        return false;
    }

    LOG_INFO("Success! At offset " << offset << ", written " << data.size() << " bytes to " << des.filename());
    return true;
}