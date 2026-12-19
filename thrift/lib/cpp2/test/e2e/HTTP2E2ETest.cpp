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

#include <atomic>
#include <chrono>
#include <future>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <folly/Portability.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Error.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Timeout.h>
#include <folly/coro/UnboundedQueue.h>
#include <folly/portability/GMock.h>
#include <folly/synchronization/Baton.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/async/HTTPClientChannel.h>
#include <thrift/lib/cpp2/test/e2e/E2ETestFixture.h>
#include <thrift/lib/cpp2/test/e2e/HTTP2TestConfig.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestRequestResponseService.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestStreamE2EService.h>
#include <thrift/lib/cpp2/transport/http2/common/SingleRpcChannel.h>

using namespace std::chrono_literals;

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

constexpr auto kWait = 10s;

class HTTP2E2ETest : public test::E2ETestFixture {
 protected:
  void serve(std::shared_ptr<AsyncProcessorFactory> handler) {
    testConfig(test::http2TestConfig(std::move(handler)));
  }

  // `expireTime` is the server's stream expire time, `window` the clients'
  // HTTP/2 stream receive window. The server aborts if its stop takes longer
  // than 5 s.
  void serve(
      std::shared_ptr<AsyncProcessorFactory> handler,
      std::optional<std::chrono::milliseconds> expireTime,
      std::optional<size_t> window) {
    auto config = test::http2TestConfig(std::move(handler));
    config.serverConfigCb = [configure = std::move(config.serverConfigCb),
                             expireTime](ThriftServer& server) mutable {
      configure(server);
      server.setWorkersJoinTimeout(5s);
      if (expireTime) {
        server.setStreamExpireTime(*expireTime);
      }
    };
    config.channelFunc =
        [this,
         window](folly::AsyncSocket::UniquePtr socket) -> RequestChannel::Ptr {
      clientEvb_.store(socket->getEventBase(), std::memory_order_relaxed);
      auto channel = HTTPClientChannel::newHTTP2Channel(std::move(socket));
      if (window) {
        channel->setFlowControl(*window, *window, 10 << 20);
      }
      return channel;
    };
    testConfig(std::move(config));
  }

  // The client's event loop is blocked until `release` is ready.
  void blockClient(std::future<void> release) {
    clientEvb_.load(std::memory_order_relaxed)
        ->runInEventBaseThread(
            [release = std::move(release)] { release.wait_for(kWait); });
  }

 private:
  std::atomic<folly::EventBase*> clientEvb_{nullptr};
};

struct EchoHandler : ServiceHandler<TestRequestResponseService> {
  folly::coro::movable_task<std::unique_ptr<std::string>> co_echo(
      std::unique_ptr<std::string> message) override {
    co_return std::move(message);
  }
  folly::coro::movable_task<void> co_canThrow() override {
    co_yield folly::coro::co_error(std::runtime_error{"undeclared"});
  }
};

template <typename T>
folly::coro::movable_task<std::optional<T>> nextWithin(
    folly::coro::AsyncGenerator<T&&>& gen,
    std::chrono::milliseconds wait = kWait) {
  auto item = co_await folly::coro::timeout(gen.next(), wait);
  if (!item) {
    co_return std::nullopt;
  }
  co_return std::move(*item);
}

// A header carrying the item's value before each item.
template <typename Header = ServerStream<int32_t>::OrderedHeader>
folly::coro::AsyncGenerator<ServerStream<int32_t>::MessageVariant&&>
headerBeforeEachItem(int32_t from, int32_t to) {
  for (int32_t i = from; i < to; ++i) {
    co_yield ServerStream<int32_t>::MessageVariant{
        Header{{{"item", std::to_string(i)}}}};
    co_yield ServerStream<int32_t>::MessageVariant{i};
  }
}

// "item N", "ordered header N" or "unordered header N" for each message.
folly::coro::movable_task<std::vector<std::string>> receiveWithHeaders(
    ClientBufferedStream<int32_t> stream) {
  using Stream = ClientBufferedStream<int32_t>;
  auto gen = std::move(stream).toAsyncGeneratorWithHeader();
  std::vector<std::string> received;
  while (auto message = co_await folly::coro::timeout(gen.next(), kWait)) {
    auto&& variant = *message;
    if (auto* item = std::get_if<int32_t>(&variant)) {
      received.push_back("item " + std::to_string(*item));
    } else if (auto* ordered = std::get_if<Stream::OrderedHeader>(&variant)) {
      received.push_back(
          "ordered header " + ordered->metadata.otherMetadata()->at("item"));
    } else if (
        auto* unordered = std::get_if<Stream::UnorderedHeader>(&variant)) {
      received.push_back(
          "unordered header " +
          unordered->metadata.otherMetadata()->at("item"));
    } else {
      received.emplace_back("unexpected");
    }
  }
  co_return received;
}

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
  for (const auto* kind : {"2", "6", "7", "99"}) {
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
  RpcOptions options;
  options.setWriteHeader("rpckind", "6");
  EXPECT_THROW(
      co_await client->co_echo(options, "hello"), TApplicationException);
  // Still serving: an unknown method is still answered.
  EXPECT_THROW(co_await client->co_echo("hello"), TApplicationException);
}

// A request-response call that sets `rpckind: 4` by hand is served as a stream
// request: it gets an error reply, and the server keeps serving.
CO_TEST_F(HTTP2E2ETest, StreamKindOnARequestResponseMethodGetsAnError) {
  serve(std::make_shared<EchoHandler>());
  auto client = makeClient<TestRequestResponseService>();
  RpcOptions options;
  options.setWriteHeader("rpckind", "4");
  EXPECT_THROW(
      co_await client->co_echo(options, "hello"), TApplicationException);
  EXPECT_EQ(co_await client->co_echo("still serving"), "still serving");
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

struct EndlessStreamHandler : ServiceHandler<TestStreamE2EService> {
  folly::Baton<> stopped;
  ServerStream<int32_t> range(int32_t from, int32_t) override {
    SCOPE_EXIT {
      stopped.post();
    };
    for (int32_t i = from;; ++i) {
      co_yield int32_t(i);
      co_await folly::coro::sleep(10ms);
    }
  }
};

CO_TEST_F(HTTP2E2ETest, StreamWithResponse) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ResponseAndServerStream<int32_t, int32_t> sync_rangeWithResponse(
        int32_t from, int32_t to) override {
      auto stream = folly::coro::co_invoke(
          [from, to]() -> folly::coro::AsyncGenerator<int32_t&&> {
            for (int32_t i = from; i <= to; ++i) {
              co_yield int32_t(i);
            }
          });
      return {to - from + 1, std::move(stream)};
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto result = co_await client->co_rangeWithResponse(0, 2);
  EXPECT_EQ(result.response, 3);
  auto gen = std::move(result.stream).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1, 2}));
}

CO_TEST_F(HTTP2E2ETest, EmptyStream) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t, int32_t) override { co_return; }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto gen = (co_await client->co_range(0, 0)).toAsyncGenerator();
  EXPECT_FALSE((co_await nextWithin(gen)).has_value());
}

CO_TEST_F(HTTP2E2ETest, StreamThrowsDeclaredException) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> canThrow(int32_t from, int32_t) override {
      co_yield int32_t(from);
      throw detail::test::StreamDeclaredException{"stream error"};
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto gen = (co_await client->co_canThrow(7, 8)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 7);
  EXPECT_THROW(co_await nextWithin(gen), detail::test::StreamDeclaredException);
}

CO_TEST_F(HTTP2E2ETest, StreamThrowsUndeclaredException) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> canThrow(int32_t from, int32_t) override {
      co_yield int32_t(from);
      throw std::runtime_error{"undeclared stream error"};
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto gen = (co_await client->co_canThrow(7, 8)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 7);
  EXPECT_THROW(co_await nextWithin(gen), TApplicationException);
}

// Dropping the stream cancels the server stream, and the connection still
// serves.
CO_TEST_F(HTTP2E2ETest, ClientCancelsTheStream) {
  auto handler = std::make_shared<EndlessStreamHandler>();
  serve(handler);
  auto client = makeClient<TestStreamE2EService>();

  {
    auto gen = (co_await client->co_range(0, 0)).toAsyncGenerator();
    EXPECT_EQ(co_await nextWithin(gen), 0);
  }

  EXPECT_TRUE(handler->stopped.try_wait_for(kWait));
  handler->stopped.reset();
  auto gen = (co_await client->co_range(100, 0)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 100);
}

// Each item reaches the client while the server is still producing: the
// server produces an item only after the client received the previous one.
CO_TEST_F(HTTP2E2ETest, ItemsArriveAsTheyAreProduced) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::coro::UnboundedQueue<int32_t> toSend;
    ServerStream<int32_t> range(int32_t, int32_t) override {
      while (true) {
        auto item = co_await toSend.dequeue();
        if (item < 0) {
          co_return;
        }
        co_yield int32_t(item);
      }
    }
  };
  auto handler = std::make_shared<Handler>();
  serve(handler);
  auto client = makeClient<TestStreamE2EService>();

  auto gen = (co_await client->co_range(0, 0)).toAsyncGenerator();
  for (int32_t i = 0; i < 5; ++i) {
    handler->toSend.enqueue(i);
    auto item = co_await nextWithin(gen);
    CO_ASSERT_TRUE(item.has_value());
    EXPECT_EQ(*item, i);
  }
  handler->toSend.enqueue(-1);
  EXPECT_FALSE((co_await nextWithin(gen)).has_value());
}

CO_TEST_F(HTTP2E2ETest, HandlerThrowsBeforeTheStream) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::coro::movable_task<ServerStream<int32_t>> co_range(
        int32_t, int32_t) override {
      co_yield folly::coro::co_error(std::runtime_error{"no stream for you"});
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  EXPECT_THROW(co_await client->co_range(0, 1), TApplicationException);
  // The connection is still usable.
  EXPECT_THROW(co_await client->co_range(0, 1), TApplicationException);
}

// Items larger than the HTTP/2 flow-control window, a client buffer of two
// items, and a consumer that stops reading for longer than the server's
// default HTTP/2 stream idle timeout (1 s).
CO_TEST_F(HTTP2E2ETest, SlowConsumerGetsEveryItem) {
  constexpr int32_t kItems = 40;
  constexpr size_t kItemBytes = 64 * 1024;
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<std::string> stringRange(int32_t from, int32_t to) override {
      for (int32_t i = from; i < to; ++i) {
        co_yield std::string(kItemBytes, static_cast<char>('a' + i % 26));
      }
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkBufferSize(2);
  auto gen =
      (co_await client->co_stringRange(options, 0, kItems)).toAsyncGenerator();
  int32_t received = 0;
  while (auto item = co_await nextWithin(gen)) {
    EXPECT_EQ(
        *item, std::string(kItemBytes, static_cast<char>('a' + received % 26)));
    if (++received == 10) {
      co_await folly::coro::sleep(1500ms);
    }
  }
  EXPECT_EQ(received, kItems);
}

// A consumer that stops reading holds the server back: it produces only its
// credits ahead of what the HTTP/2 windows hold.
CO_TEST_F(HTTP2E2ETest, ConsumerThatStopsReadingHoldsTheServerBack) {
  constexpr int32_t kItems = 5000;
  struct Handler : ServiceHandler<TestStreamE2EService> {
    std::atomic<int32_t> produced{0};
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; i < to; ++i) {
        produced.fetch_add(1, std::memory_order_relaxed);
        co_yield int32_t(i);
      }
    }
  };
  auto handler = std::make_shared<Handler>();
  serve(handler, /* expireTime = */ std::nullopt, /* window = */ 1024);
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkBufferSize(3);
  auto gen = (co_await client->co_range(options, 0, kItems)).toAsyncGenerator();
  co_await folly::coro::sleep(300ms);
  EXPECT_LT(handler->produced.load(std::memory_order_relaxed), 1000);

  int32_t received = 0;
  while (auto item = co_await nextWithin(gen)) {
    EXPECT_EQ(*item, received++);
  }
  EXPECT_EQ(received, kItems);
}

// As on Rocket, a server stop ends open streams instead of waiting for them.
CO_TEST_F(HTTP2E2ETest, ServerStopEndsOpenStreams) {
  auto handler = std::make_shared<EndlessStreamHandler>();
  serve(handler, /* expireTime = */ std::nullopt, /* window = */ std::nullopt);
  auto client = makeClient<TestStreamE2EService>();
  auto gen = (co_await client->co_range(0, 0)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 0);

  stopServer();

  EXPECT_TRUE(handler->stopped.try_wait_for(kWait));
  try {
    while (co_await nextWithin(gen)) {
    }
    ADD_FAILURE() << "expected the stream to fail";
  } catch (const std::exception& ex) {
    EXPECT_THAT(ex.what(), testing::HasSubstr("Server closing connection"));
  }
}

// A client that does not read cannot hold up the server's stop.
CO_TEST_F(HTTP2E2ETest, ServerStopEndsStreamsWhoseClientDoesNotRead) {
  auto handler = std::make_shared<EndlessStreamHandler>();
  serve(handler, /* expireTime = */ std::nullopt, /* window = */ 8);
  auto client = makeClient<TestStreamE2EService>();
  auto stream = co_await client->co_range(0, 0);

  std::promise<void> release;
  blockClient(release.get_future());
  const auto start = std::chrono::steady_clock::now();
  stopServer();
  EXPECT_LT(std::chrono::steady_clock::now() - start, 4s);
  EXPECT_TRUE(handler->stopped.try_wait_for(kWait));
  release.set_value();
}

// Response headers set before the stream starts reach the client.
CO_TEST_F(HTTP2E2ETest, StreamResponseHeaders) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::coro::movable_task<ServerStream<int32_t>> co_range(
        int32_t from, int32_t) override {
      getRequestContext()->getHeader()->setHeader("x-stream-test", "hello");
      co_return folly::coro::co_invoke(
          [from]() -> folly::coro::AsyncGenerator<int32_t&&> {
            co_yield int32_t(from);
          });
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  auto gen = (co_await client->co_range(options, 3, 3)).toAsyncGenerator();
  EXPECT_EQ(options.getReadHeaders().at("x-stream-test"), "hello");
  EXPECT_EQ(co_await nextWithin(gen), 3);
  EXPECT_FALSE((co_await nextWithin(gen)).has_value());
}

// With a buffer of one item, a header before each item must not stall the
// stream: the client returns the header's credit.
CO_TEST_F(HTTP2E2ETest, StreamHeadersDoNotStallTheStream) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      return headerBeforeEachItem(from, to);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 0, 3)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1, 2}));
}

CO_TEST_F(HTTP2E2ETest, OrderedStreamHeadersKeepTheirPlace) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      return headerBeforeEachItem(from, to);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto stream = co_await client->co_range(0, 2);
  EXPECT_EQ(
      co_await receiveWithHeaders(std::move(stream)),
      (std::vector<std::string>{
          "ordered header 0", "item 0", "ordered header 1", "item 1"}));
}

// HTTP/2 keeps the order the server sent them in.
CO_TEST_F(HTTP2E2ETest, UnorderedStreamHeadersReachTheClient) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      return headerBeforeEachItem<ServerStream<int32_t>::UnorderedHeader>(
          from, to);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto stream = co_await client->co_range(0, 2);
  EXPECT_EQ(
      co_await receiveWithHeaders(std::move(stream)),
      (std::vector<std::string>{
          "unordered header 0", "item 0", "unordered header 1", "item 1"}));
}

// The client returns no credit for an unordered header, so it must not use
// one: with a buffer of one item, the stream would stall.
CO_TEST_F(HTTP2E2ETest, UnorderedStreamHeadersDoNotUseCredits) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      return headerBeforeEachItem<ServerStream<int32_t>::UnorderedHeader>(
          from, to);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 0, 3)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1, 2}));
}

CO_TEST_F(HTTP2E2ETest, InlineSubscriberSkipsStreamHeaders) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      return headerBeforeEachItem(from, to);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  auto stream = co_await client->co_range(0, 3);
  folly::Baton<> done;
  std::vector<int32_t> received;
  bool failed = false;
  std::move(stream).subscribeInline([&](folly::Try<int32_t>&& next) {
    if (next.hasValue()) {
      received.push_back(*next);
      return;
    }
    failed = next.hasException();
    done.post();
  });
  EXPECT_TRUE(done.try_wait_for(kWait));
  EXPECT_FALSE(failed);
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1, 2}));
}

CO_TEST_F(HTTP2E2ETest, ConcurrentStreamsOnOneConnection) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; i <= to; ++i) {
        co_yield int32_t(i);
        co_await folly::coro::sleep(1ms);
      }
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeStickyClient<TestStreamE2EService>();

  std::vector<folly::coro::movable_task<std::vector<int32_t>>> streams;
  streams.reserve(8);
  for (int32_t s = 0; s < 8; ++s) {
    streams.push_back(
        folly::coro::co_invoke(
            [&, s]() -> folly::coro::movable_task<std::vector<int32_t>> {
              auto gen = (co_await client->co_range(s * 100, s * 100 + 19))
                             .toAsyncGenerator();
              std::vector<int32_t> items;
              while (auto item = co_await nextWithin(gen)) {
                items.push_back(*item);
              }
              co_return items;
            }));
  }
  auto results = co_await folly::coro::collectAllRange(std::move(streams));
  for (int32_t s = 0; s < 8; ++s) {
    std::vector<int32_t> expected;
    for (int32_t i = s * 100; i <= s * 100 + 19; ++i) {
      expected.push_back(i);
    }
    EXPECT_EQ(results[s], expected);
  }
}

// The client reports a chunk timeout and cancels the server stream.
CO_TEST_F(HTTP2E2ETest, ChunkTimeout) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::Baton<> stopped;
    ServerStream<int32_t> range(int32_t from, int32_t) override {
      SCOPE_EXIT {
        stopped.post();
      };
      co_yield int32_t(from);
      co_await folly::coro::sleep(3s);
      co_yield int32_t(from + 1);
    }
  };
  auto handler = std::make_shared<Handler>();
  serve(handler);
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkTimeout(300ms);
  auto gen = (co_await client->co_range(options, 0, 1)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 0);
  try {
    co_await nextWithin(gen);
    ADD_FAILURE() << "expected a chunk timeout";
  } catch (const transport::TTransportException& ex) {
    EXPECT_EQ(ex.getType(), transport::TTransportException::TIMED_OUT);
  }
  EXPECT_TRUE(handler->stopped.try_wait_for(1s));
}

CO_TEST_F(HTTP2E2ETest, FirstChunkTimeout) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t) override {
      co_await folly::coro::sleep(3s);
      co_yield int32_t(from);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setFirstChunkTimeout(300ms);
  options.setChunkTimeout(10s);
  auto gen = (co_await client->co_range(options, 0, 1)).toAsyncGenerator();
  try {
    co_await nextWithin(gen);
    ADD_FAILURE() << "expected a first chunk timeout";
  } catch (const transport::TTransportException& ex) {
    EXPECT_EQ(ex.getType(), transport::TTransportException::TIMED_OUT);
    EXPECT_THAT(ex.what(), testing::HasSubstr("first chunk timeout"));
  }
}

// After the first item, the chunk timeout applies.
CO_TEST_F(HTTP2E2ETest, FirstChunkTimeoutCoversOnlyTheFirstItem) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t) override {
      co_yield int32_t(from);
      co_await folly::coro::sleep(2s);
      co_yield int32_t(from + 1);
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setFirstChunkTimeout(1s);
  options.setChunkTimeout(10s);
  auto gen = (co_await client->co_range(options, 0, 1)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1}));
}

// As on Rocket, the chunk timeout runs only while the client has credits.
CO_TEST_F(HTTP2E2ETest, ChunkTimeoutIgnoresASlowConsumer) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; i < to; ++i) {
        co_yield int32_t(i);
      }
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkBufferSize(1);
  options.setChunkTimeout(1s);
  // Enough items that the stream stays open.
  auto gen =
      (co_await client->co_range(options, 0, 1'000'000)).toAsyncGenerator();
  for (int32_t i = 0; i < 2; ++i) {
    EXPECT_EQ(co_await nextWithin(gen), i);
    co_await folly::coro::sleep(1500ms);
  }
}

// A consumer that stops reading for the stream expire time is reset, and the
// server stream ends.
CO_TEST_F(HTTP2E2ETest, ExpireTimeResetsAConsumerThatStopsReading) {
  auto handler = std::make_shared<EndlessStreamHandler>();
  serve(handler, /* expireTime = */ 300ms, /* window = */ 8);
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 0, 0)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 0);

  EXPECT_TRUE(handler->stopped.try_wait_for(kWait));
}

// The expire time applies only while the server waits for the client: a
// server that is slow to produce keeps its stream.
CO_TEST_F(HTTP2E2ETest, ExpireTimeDoesNotCutASlowServer) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; i < to; ++i) {
        co_await folly::coro::sleep(700ms);
        co_yield int32_t(i);
      }
    }
  };
  serve(
      std::make_shared<Handler>(),
      /* expireTime = */ 300ms,
      /* window = */ std::nullopt);
  auto client = makeClient<TestStreamE2EService>();

  auto gen = (co_await client->co_range(0, 3)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1, 2}));
}

// The client's request timeout covers only the first response.
CO_TEST_F(HTTP2E2ETest, SlowServerOutlivesTheRequestTimeout) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; i < to; ++i) {
        co_await folly::coro::sleep(700ms);
        co_yield int32_t(i);
      }
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setTimeout(300ms);
  auto gen = (co_await client->co_range(options, 0, 3)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{0, 1, 2}));
}

// A stream whose client stops reading the connection ends after the expire
// time.
CO_TEST_F(HTTP2E2ETest, ExpireTimeCutsAStalledClient) {
  auto handler = std::make_shared<EndlessStreamHandler>();
  serve(handler, /* expireTime = */ 300ms, /* window = */ 8);
  auto client = makeClient<TestStreamE2EService>();
  auto gen = (co_await client->co_range(0, 0)).toAsyncGenerator();

  std::promise<void> release;
  blockClient(release.get_future());

  EXPECT_TRUE(handler->stopped.try_wait_for(2500ms));
  release.set_value();
}

// The request has ended, so the session's idle timeout does not run while the
// handler does.
CO_TEST_F(HTTP2E2ETest, HandlerSlowerThanTheIdleTimeout) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::coro::movable_task<ServerStream<int32_t>> co_range(
        int32_t from, int32_t) override {
      co_await folly::coro::sleep(1500ms);
      co_return folly::coro::co_invoke(
          [from]() -> folly::coro::AsyncGenerator<int32_t&&> {
            co_yield int32_t(from);
          });
    }
  };
  serve(std::make_shared<Handler>());
  auto client = makeClient<TestStreamE2EService>();

  RpcOptions options;
  options.setTimeout(kWait);
  auto gen = (co_await client->co_range(options, 7, 7)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 7);
}

// TSAN drains it about 10 times slower.
constexpr size_t kLargeItemBytes =
    folly::kIsSanitizeThread ? size_t{4} << 20 : size_t{32} << 20;

// A client that reads slowly but steadily keeps a large item flowing: each
// read restarts the expire time.
CO_TEST_F(HTTP2E2ETest, ExpireTimeDoesNotCutASlowTransfer) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<std::string> stringRange(int32_t, int32_t) override {
      co_yield std::string(kLargeItemBytes, 'x');
      // Keeps the stream open while the item drains.
      co_await folly::coro::sleep(100ms);
      co_yield std::string("end");
    }
  };
  serve(
      std::make_shared<Handler>(),
      /* expireTime = */ 200ms,
      /* window = */ 1024);
  auto client = makeClient<TestStreamE2EService>();

  auto gen = (co_await client->co_stringRange(0, 2)).toAsyncGenerator();
  auto item = co_await nextWithin(gen, 60s);
  CO_ASSERT_TRUE(item.has_value());
  EXPECT_EQ(item->size(), kLargeItemBytes);
  EXPECT_EQ(co_await nextWithin(gen), "end");
  EXPECT_FALSE((co_await nextWithin(gen)).has_value());
}

} // namespace
} // namespace apache::thrift
