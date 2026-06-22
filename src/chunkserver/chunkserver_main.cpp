#include <grpcpp/grpcpp.h>

#include <iostream>

#include "chunkserver.h"
#include "fs/local_file_system.h"
#include "utils/logger.h"

using namespace mini_fs;
int main() {
  LOG_INFO("Hello, project ");
  return 0;
}