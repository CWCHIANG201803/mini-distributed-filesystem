#include "utils/logger.h"

#include <gtest/gtest.h>

#include <iostream>
#include <regex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace mini_fs {

class StreamCapture {
 public:
  explicit StreamCapture(std::ostream& target)
      : target_(target), orig_buf_(target.rdbuf(buffer_.rdbuf())) {}

  ~StreamCapture() { target_.rdbuf(orig_buf_); }

  StreamCapture(const StreamCapture&) = delete;
  StreamCapture& operator=(const StreamCapture&) = delete;

  std::string Str() const { return buffer_.str(); }

 private:
  std::ostream& target_;
  std::ostringstream buffer_;
  std::streambuf* orig_buf_;
};

class LoggerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    Logger::enable_info = true;
    Logger::enable_warn = true;
    Logger::enable_error = true;
    Logger::enable_debug = true;
    Logger::SetProcessNodeId("");
  }

  void TearDown() override { Logger::SetProcessNodeId(""); }
};

TEST_F(LoggerTest, FormatsTimestampThreadIdAndLevelToStderr) {
  std::string output;
  {
    StreamCapture capture(std::cerr);
    LOG_INFO("hello " << 42);
    LOG_ERROR("disk full");
    output = capture.Str();
  }

  std::istringstream iss(output);
  std::string line1;
  std::string line2;
  ASSERT_TRUE(std::getline(iss, line1));
  ASSERT_TRUE(std::getline(iss, line2));

  const std::regex info_pattern(
      R"(^\[\d{2}:\d{2}:\d{2}\.\d{3}\] \[T:\d+\] \[INFO\] hello 42$)");
  const std::regex error_pattern(
      R"(^\[\d{2}:\d{2}:\d{2}\.\d{3}\] \[T:\d+\] \[ERROR\] disk full$)");
  EXPECT_TRUE(std::regex_match(line1, info_pattern)) << "Actual: " << line1;
  EXPECT_TRUE(std::regex_match(line2, error_pattern)) << "Actual: " << line2;
}

TEST_F(LoggerTest, NodeIdProcessDefaultAndNestedScopedOverride) {
  Logger::SetProcessNodeId("Master");

  std::string out_default;
  std::string out_cs1;
  std::string out_cs2;
  std::string out_restored_cs1;
  std::string out_restored_master;

  {
    StreamCapture capture(std::cerr);
    LOG_INFO("step1");
    out_default = capture.Str();
  }
  {
    Logger::ScopedNodeContext cs1_guard("CS-50051");
    {
      StreamCapture capture(std::cerr);
      LOG_WARN("step2");
      out_cs1 = capture.Str();
    }
    {
      Logger::ScopedNodeContext cs2_guard("CS-50052");
      StreamCapture capture(std::cerr);
      LOG_INFO("step3");
      out_cs2 = capture.Str();
    }
    {
      StreamCapture capture(std::cerr);
      LOG_INFO("step4");
      out_restored_cs1 = capture.Str();
    }
  }
  {
    StreamCapture capture(std::cerr);
    LOG_INFO("step5");
    out_restored_master = capture.Str();
  }

  EXPECT_NE(out_default.find("[Master]"), std::string::npos);
  EXPECT_NE(out_cs1.find("[CS-50051]"), std::string::npos);
  EXPECT_NE(out_cs2.find("[CS-50052]"), std::string::npos);
  EXPECT_NE(out_restored_cs1.find("[CS-50051]"), std::string::npos);
  EXPECT_NE(out_restored_master.find("[Master]"), std::string::npos);
}

TEST_F(LoggerTest, DisabledLevelShortCircuitsEvaluation) {
  Logger::enable_debug = false;
  bool evaluated = false;
  auto expensive_arg = [&evaluated]() -> int {
    evaluated = true;
    return 123;
  };

  std::string output;
  {
    StreamCapture capture(std::cerr);
    LOG_DEBUG("value=" << expensive_arg());
    output = capture.Str();
  }

  EXPECT_FALSE(evaluated);
  EXPECT_TRUE(output.empty());
}

TEST_F(LoggerTest, ReentrantLoggingDoesNotDeadlock) {
  auto inner_helper = []() -> int {
    LOG_DEBUG("inside helper");
    return 99;
  };

  std::string output;
  {
    StreamCapture capture(std::cerr);
    LOG_INFO("outer value=" << inner_helper());
    output = capture.Str();
  }

  EXPECT_NE(output.find("[DEBUG] inside helper\n"), std::string::npos);
  EXPECT_NE(output.find("[INFO] outer value=99\n"), std::string::npos);
}

TEST_F(LoggerTest, MultiThreadedAtomicLinesAndTsanClean) {
  constexpr int kThreads = 8;
  constexpr int kLinesPerThread = 200;

  std::string output;
  {
    StreamCapture capture(std::cerr);
    std::vector<std::jthread> workers;
    workers.reserve(kThreads);

    for (int t = 0; t < kThreads; ++t) {
      workers.emplace_back([t]() {
        Logger::ScopedNodeContext guard("CS-" + std::to_string(t));
        for (int i = 0; i < kLinesPerThread; ++i) {
          LOG_INFO("worker=" << t << " seq=" << i);
        }
      });
    }
    workers.clear();  // 確保所有執行緒結束後才還原 std::cerr 的 rdbuf
    output = capture.Str();
  }

  std::istringstream iss(output);
  std::string line;
  int line_count = 0;
  const std::regex line_pattern(
      R"(^\[\d{2}:\d{2}:\d{2}\.\d{3}\] \[CS-\d+\] \[T:\d+\] \[INFO\] worker=\d+ seq=\d+$)");
  while (std::getline(iss, line)) {
    ASSERT_TRUE(std::regex_match(line, line_pattern)) << "Torn line: " << line;
    ++line_count;
  }
  EXPECT_EQ(line_count, kThreads * kLinesPerThread);
}

}  // namespace mini_fs