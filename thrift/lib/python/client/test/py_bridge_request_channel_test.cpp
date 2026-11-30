/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <memory>
#include <utility>

#include <gtest/gtest.h>

#include <folly/ExceptionWrapper.h>
#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Future.h>
#include <folly/io/IOBuf.h>

#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/async/RequestChannel.h>
#include <thrift/lib/cpp2/async/RpcTypes.h>
#include <thrift/lib/python/client/py_bridge/PyBridgeRequestChannel.h> // @manual=//thrift/lib/python/client/py_bridge:py_bridge_channel__cython-lib

namespace apache::thrift::python::client {
namespace {

class RecordingCallback : public RequestClientCallback {
 public:
  void onResponse(ClientReceiveState&&) noexcept override { ++responses; }
  void onResponseError(folly::exception_wrapper ew) noexcept override {
    ++errors;
    error = std::move(ew);
  }
  bool isInlineSafe() const override { return true; }

  int responses{0};
  int errors{0};
  folly::exception_wrapper error;
};

class PyBridgeRequestChannelTest : public testing::TestWithParam<bool> {
 protected:
  template <RpcKind Kind>
  void checkUnsupported(const char* message) {
    bool dispatched = false;
    RequestChannel::Ptr channel = PyBridgeRequestChannel::newChannel(
        protocol::T_COMPACT_PROTOCOL,
        [&](auto, RpcKind) {
          dispatched = true;
          return folly::makeSemiFuture(std::unique_ptr<folly::IOBuf>{});
        },
        &folly::InlineExecutor::instance());
    RecordingCallback result;
    auto callback = [&] {
      RequestClientCallback::Ptr cb(&result);
      if constexpr (Kind == RpcKind::SINGLE_REQUEST_STREAMING_RESPONSE) {
        return createStreamClientCallback(std::move(cb), {});
      } else if constexpr (Kind == RpcKind::SINK) {
        return createSinkClientCallback(std::move(cb));
      } else {
        return createBiDiClientCallback(std::move(cb), {});
      }
    }();
    const RpcOptions options;
    if (GetParam()) {
      channel->sendRequestAsync<Kind>(
          RpcOptions{},
          "unsupported",
          SerializedRequest{nullptr},
          nullptr,
          callback,
          nullptr);
    } else {
      channel->sendRequestAsync<Kind>(
          options,
          "unsupported",
          SerializedRequest{nullptr},
          nullptr,
          callback,
          nullptr);
    }
    EXPECT_FALSE(dispatched);
    EXPECT_EQ(result.responses, 0);
    ASSERT_EQ(result.errors, 1);
    const auto* error =
        result.error.get_exception<transport::TTransportException>();
    ASSERT_NE(error, nullptr);
    EXPECT_EQ(error->getType(), transport::TTransportException::NOT_SUPPORTED);
    EXPECT_STREQ(error->what(), message);
  }
};

TEST_P(PyBridgeRequestChannelTest, StreamCompletesWithUnsupportedError) {
  checkUnsupported<RpcKind::SINGLE_REQUEST_STREAMING_RESPONSE>(
      "Python bridge channel does not support stream RPCs");
}

TEST_P(PyBridgeRequestChannelTest, SinkCompletesWithUnsupportedError) {
  checkUnsupported<RpcKind::SINK>(
      "Python bridge channel does not support sink RPCs");
}

TEST_P(PyBridgeRequestChannelTest, BiDiCompletesWithUnsupportedError) {
  checkUnsupported<RpcKind::BIDIRECTIONAL_STREAM>(
      "Python bridge channel does not support bidirectional stream RPCs");
}

INSTANTIATE_TEST_SUITE_P(
    RpcOptionsOverloads, PyBridgeRequestChannelTest, testing::Bool());

} // namespace
} // namespace apache::thrift::python::client
