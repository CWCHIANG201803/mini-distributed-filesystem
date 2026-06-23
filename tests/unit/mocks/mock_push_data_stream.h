#pragma once
#include <gmock/gmock.h>
#include <grpcpp/grpcpp.h>

#include "network/i_push_data_stream.h"

namespace mini_fs {
class MockPushDataStream : public IPushDataStream {
 public:
  MOCK_METHOD(bool, Write, (const mini_fs::PushDataRequest&), (override));
  MOCK_METHOD(grpc::Status, Finish, (), (override));
};
}  // namespace mini_fs