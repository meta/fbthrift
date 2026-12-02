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

#include <stdexcept>
#include <string>

#include <folly/coro/Error.h>
#include <folly/coro/GtestHelpers.h>
#include <proxygen/httpserver/HTTPServerOptions.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/async/HTTPClientChannel.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/test/e2e/E2ETestFixture.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestRequestResponseService.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestStreamE2EService.h>
#include <thrift/lib/cpp2/transport/http2/common/HTTP2RoutingHandler.h>
#include <thrift/lib/cpp2/transport/http2/common/SingleRpcChannel.h>

namespace apache::thrift {

namespace detail {
// Plugins have thrown on a malformed framework metadata header and set no
// buffer for an empty one.
THRIFT_PLUGGABLE_FUNC_SET(
    void,
    handleFrameworkMetadataHTTPHeader,
    const transport::THeader::StringToStringMap& headers,
    RequestRpcMetadata* metadata) {
  const auto header = headers.find("thrift_fmhk");
  if (header == headers.end()) {
    return;
  }
  if (header->second.empty()) {
    metadata->frameworkMetadata() = nullptr;
    return;
  }
  throw std::invalid_argument("Malformed framework metadata");
}
} // namespace detail

namespace {

using detail::test::TestRequestResponseService;
using detail::test::TestStreamE2EService;

// A ThriftServer with the HTTP/2 routing handler, and clients on
// HTTPClientChannel.
class HTTP2E2ETest : public test::E2ETestFixture {
 protected:
  void serve(std::shared_ptr<AsyncProcessorFactory> handler) {
    testConfig({
        .handler = std::move(handler),
        .serverConfigCb =
            [](ThriftServer& server) {
              auto options = std::make_unique<proxygen::HTTPServerOptions>();
              options->threads =
                  static_cast<size_t>(server.getNumIOWorkerThreads());
              options->idleTimeout = server.getIdleTimeout();
              server.addRoutingHandler(
                  std::make_unique<HTTP2RoutingHandler>(
                      std::move(options), server.getThriftProcessor(), server));
            },
        .channelFunc =
            [](folly::AsyncSocket::UniquePtr socket) -> RequestChannel::Ptr {
          return HTTPClientChannel::newHTTP2Channel(std::move(socket));
        },
    });
  }
};

struct EchoHandler : ServiceHandler<TestRequestResponseService> {
  folly::coro::Task<std::unique_ptr<std::string>> co_echo(
      std::unique_ptr<std::string> message) override {
    co_return std::move(message);
  }
  folly::coro::Task<void> co_canThrow() override {
    co_yield folly::coro::co_error(std::runtime_error{"undeclared"});
  }
};

CO_TEST_F(HTTP2E2ETest, RequestResponseStillWorks) {
  serve(std::make_shared<EchoHandler>());
  auto client = makeClient<TestRequestResponseService>();
  EXPECT_EQ(co_await client->co_echo("hello"), "hello");
}

// A request with an rpc kind the method or the transport cannot serve gets an
// error reply, and the server keeps serving. Without the rpc kind check this
// used to abort the server.
CO_TEST_F(HTTP2E2ETest, UnservableRpcKindIsAnsweredWithAnError) {
  serve(std::make_shared<EchoHandler>());
  auto client = makeClient<TestRequestResponseService>();
  for (const auto* kind : {"2", "4", "6", "7", "99"}) {
    RpcOptions options;
    options.setWriteHeader("rpckind", kind);
    EXPECT_THROW(
        co_await client->co_echo(options, "hello"), TApplicationException)
        << "rpckind " << kind;
    EXPECT_THROW(co_await client->co_canThrow(options), TApplicationException)
        << "rpckind " << kind;
  }
  EXPECT_EQ(co_await client->co_echo("still serving"), "still serving");
}

CO_TEST_F(HTTP2E2ETest, UnknownMethodWithStreamKindIsAnsweredWithAnError) {
  struct Handler : ServiceHandler<TestStreamE2EService> {};
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestRequestResponseService>();
  for (const auto* kind : {"4", "6"}) {
    RpcOptions options;
    options.setWriteHeader("rpckind", kind);
    EXPECT_THROW(
        co_await client->co_echo(options, "hello"), TApplicationException)
        << "rpckind " << kind;
  }
  // Still serving: an unknown method is still answered.
  EXPECT_THROW(co_await client->co_echo("hello"), TApplicationException);
}

CO_TEST_F(HTTP2E2ETest, OutOfRangePriorityIsIgnored) {
  serve(std::make_shared<EchoHandler>());
  auto client = makeClient<TestRequestResponseService>();
  for (const auto* priority : {"-1", "-2147483648", "5"}) {
    RpcOptions options;
    options.setWriteHeader("thrift_priority", priority);
    EXPECT_EQ(co_await client->co_echo(options, "hello"), "hello")
        << "thrift_priority " << priority;
  }
}

CO_TEST_F(HTTP2E2ETest, FrameworkMetadataWithoutBufferIsAnsweredWithAnError) {
  serve(std::make_shared<EchoHandler>());
  auto client = makeClient<TestRequestResponseService>();
  RpcOptions options;
  options.setWriteHeader("thrift_fmhk", "");
  EXPECT_THROW(
      co_await client->co_echo(options, "hello"), TApplicationException);
  EXPECT_EQ(co_await client->co_echo("still serving"), "still serving");
}

CO_TEST_F(HTTP2E2ETest, MalformedFrameworkMetadataIsAnsweredWithAnError) {
  serve(std::make_shared<EchoHandler>());
  auto client = makeClient<TestRequestResponseService>();
  RpcOptions options;
  options.setWriteHeader("thrift_fmhk", "!!!");
  try {
    co_await client->co_echo(options, "hello");
    ADD_FAILURE() << "expected an error";
  } catch (const TApplicationException& ex) {
    EXPECT_NE(
        std::string_view(ex.what()).find("Malformed framework metadata"),
        std::string_view::npos)
        << ex.what();
  }
  EXPECT_EQ(co_await client->co_echo("still serving"), "still serving");
}

} // namespace
} // namespace apache::thrift
