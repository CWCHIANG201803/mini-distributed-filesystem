#pragma once

#include <grpcpp/grpcpp.h>

#include "mini_fs.grpc.pb.h"

namespace mini_fs {

class IPushDataStream {
 public:
  virtual ~IPushDataStream() = default;

  // 不斷寫入碎塊
  virtual bool Write(const mini_fs::PushDataRequest& request) = 0;

  // 寫完收工，並等待下一站回傳最終的 Status
  virtual grpc::Status Finish() = 0;
};
}  // namespace mini_fs
