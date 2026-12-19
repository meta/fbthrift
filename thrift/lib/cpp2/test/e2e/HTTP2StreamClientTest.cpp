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

// The client side of streams over HTTP/2, against a fake HTTP/2 server.

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/Synchronized.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBaseManager.h>
#include <folly/synchronization/Baton.h>
#include <proxygen/httpserver/RequestHandler.h>
#include <proxygen/httpserver/ResponseBuilder.h>
#include <proxygen/httpserver/ScopedHTTPServer.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/async/HTTPClientChannel.h>
#include <thrift/lib/cpp2/async/HTTPStreamFraming.h>
#include <thrift/lib/cpp2/async/PooledRequestChannel.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestStreamE2EService.h>

using namespace std::chrono_literals;

namespace apache::thrift {
namespace {

namespace http_stream = detail::http_stream;
using detail::test::TestStreamE2EService;
using transport::TTransportException;

constexpr auto kWait = 10s;

// The compact reply envelope of a stream method's first response.
std::unique_ptr<folly::IOBuf> firstResponseFrame() {
  folly::IOBufQueue queue;
  CompactProtocolWriter writer;
  writer.setOutput(&queue);
  writer.writeMessageBegin("range", MessageType::T_REPLY, 0);
  writer.writeStructBegin("");
  writer.writeFieldStop();
  writer.writeStructEnd();
  writer.writeMessageEnd();
  return http_stream::encodeFrame(
      http_stream::FrameType::FIRST_RESPONSE, queue.move());
}

// A stream item: the compact result struct with the i32 in field 0.
std::unique_ptr<folly::IOBuf> itemFrame(int32_t item) {
  folly::IOBufQueue queue;
  CompactProtocolWriter writer;
  writer.setOutput(&queue);
  writer.writeStructBegin("");
  writer.writeFieldBegin("", protocol::T_I32, 0);
  writer.writeI32(item);
  writer.writeFieldEnd();
  writer.writeFieldStop();
  writer.writeStructEnd();
  return http_stream::encodePayloadFrame(
      http_stream::FrameType::PAYLOAD, StreamPayload(queue.move(), {}));
}

// An item of `bytes` bytes. The tests that send it never read it.
std::unique_ptr<folly::IOBuf> largeItemFrame(size_t bytes) {
  return http_stream::encodePayloadFrame(
      http_stream::FrameType::PAYLOAD,
      StreamPayload(folly::IOBuf::copyBuffer(std::string(bytes, 'x')), {}));
}

std::unique_ptr<folly::IOBuf> unorderedHeaderFrame(std::string value) {
  HeadersPayloadContent headers;
  headers.otherMetadata().ensure()["k"] = std::move(value);
  return http_stream::encodeHeadersFrame(headers);
}

// A payload without data.
std::unique_ptr<folly::IOBuf> orderedHeaderFrame(std::string value) {
  StreamPayloadMetadata metadata;
  metadata.otherMetadata().ensure()["k"] = std::move(value);
  return http_stream::encodePayloadFrame(
      http_stream::FrameType::PAYLOAD,
      StreamPayload(folly::IOBuf::create(0), std::move(metadata)));
}

std::unique_ptr<folly::IOBuf> completeFrame() {
  return http_stream::encodeFrame(http_stream::FrameType::COMPLETE);
}

std::unique_ptr<folly::IOBuf> rpcErrorFrame(std::string what) {
  StreamRpcError error;
  error.code() = StreamRpcErrorCode::UNKNOWN;
  error.what_utf8() = std::move(what);
  return http_stream::encodeFrame(
      http_stream::FrameType::RPC_ERROR,
      CompactSerializer::serialize<folly::IOBufQueue>(error).move());
}

// The compact reply envelope of an undeclared exception.
std::unique_ptr<folly::IOBuf> exceptionReply(const std::string& message) {
  folly::IOBufQueue queue;
  CompactProtocolWriter writer;
  writer.setOutput(&queue);
  writer.writeMessageBegin("range", MessageType::T_EXCEPTION, 0);
  TApplicationException(message).write(&writer);
  writer.writeMessageEnd();
  return queue.move();
}

template <typename... Frames>
std::unique_ptr<folly::IOBuf> concat(Frames... frames) {
  folly::IOBufQueue queue;
  (queue.append(std::move(frames)), ...);
  return queue.move();
}

// A fake HTTP/2 server. It answers a request as soon as its headers arrive.
class FakeServer {
 public:
  struct Response {
    uint16_t status{200};
    bool stream{true};
    std::unique_ptr<folly::IOBuf> body;
    // Ends the response after the body.
    bool end{true};
    // Sends the response this long after the request's headers.
    std::chrono::milliseconds delay{0};
    // Resets the HTTP/2 stream this long after the body.
    std::optional<std::chrono::milliseconds> resetAfter;
    // Sent `laterEvery` apart after the body, while the response is open.
    std::vector<std::unique_ptr<folly::IOBuf>> later;
    std::chrono::milliseconds laterEvery{100};
  };

  FakeServer() {
    proxygen::HTTPServerOptions options;
    options.threads = 1;
    options.handlerFactories =
        proxygen::RequestHandlerChain().addThen<HandlerFactory>(this).build();
    server_ = proxygen::ScopedHTTPServer::start(
        proxygen::HTTPServer::IPConfig(
            folly::SocketAddress("::1", 0),
            proxygen::HTTPServer::Protocol::HTTP2),
        std::move(options));
  }

  // The answer to the next request.
  void respond(Response response) { *next_.wlock() = std::move(response); }

  std::string requestHeader(const std::string& name) {
    return request_.withRLock([&](const auto& request) {
      return request ? request->getHeaders().getSingleOrEmpty(name) : "";
    });
  }

  std::string requestBody() { return requestBody_.copy(); }

  // A stream client on HTTPClientChannel. `window` is its HTTP/2 stream
  // receive window.
  std::unique_ptr<Client<TestStreamE2EService>> makeClient(
      std::optional<size_t> window = std::nullopt) {
    return std::make_unique<Client<TestStreamE2EService>>(
        PooledRequestChannel::newChannel(
            [address = folly::SocketAddress("::1", server_->getPort()),
             window](folly::EventBase& evb) {
              auto channel = HTTPClientChannel::newHTTP2Channel(
                  folly::AsyncSocket::newSocket(&evb, address));
              if (window) {
                channel->setFlowControl(*window, *window, 10 << 20);
              }
              return channel;
            }));
  }

  // Posted when the client first resets an HTTP/2 stream.
  folly::Baton<> reset;
  // Posted when the client first ends a request body.
  folly::Baton<> requestEnded;
  // Whether flow control holds the response back.
  std::atomic<bool> egressPaused{false};

 private:
  class Handler : public proxygen::RequestHandler {
   public:
    explicit Handler(FakeServer& server) : server_(server) {}

    void onRequest(
        std::unique_ptr<proxygen::HTTPMessage> request) noexcept override {
      *server_.request_.wlock() = std::move(request);
      auto response = std::exchange(*server_.next_.wlock(), Response{});
      if (response.delay.count() == 0) {
        send(std::move(response));
        return;
      }
      const auto delay = static_cast<uint32_t>(response.delay.count());
      folly::EventBaseManager::get()->getEventBase()->runAfterDelay(
          [this, open = open_, response = std::move(response)]() mutable {
            if (*open) {
              send(std::move(response));
            }
          },
          delay);
    }

    void onBody(std::unique_ptr<folly::IOBuf> body) noexcept override {
      server_.requestBody_.wlock()->append(
          body->moveToFbString().toStdString());
    }

    void onEOM() noexcept override {
      // A test can send several requests.
      if (!server_.requestEnded.ready()) {
        server_.requestEnded.post();
      }
    }

    void onUpgrade(proxygen::UpgradeProtocol) noexcept override {}

    void requestComplete() noexcept override {
      *open_ = false;
      delete this;
    }

    void onError(proxygen::ProxygenError) noexcept override {
      if (!server_.reset.ready()) {
        server_.reset.post();
      }
      *open_ = false;
      delete this;
    }

    void onEgressPaused() noexcept override {
      server_.egressPaused.store(true, std::memory_order_relaxed);
    }

    void onEgressResumed() noexcept override {
      server_.egressPaused.store(false, std::memory_order_relaxed);
    }

   private:
    void send(Response response) {
      proxygen::ResponseBuilder builder(downstream_);
      builder.status(response.status, "Fake");
      if (response.stream) {
        builder.header(
            std::string(http_stream::kHeader),
            std::string(http_stream::kVersion));
      }
      if (response.body) {
        builder.body(std::move(response.body));
      }
      if (response.end) {
        builder.sendWithEOM();
      } else {
        builder.send();
      }
      if (response.resetAfter) {
        // Once the body has gone out.
        folly::EventBaseManager::get()->getEventBase()->runAfterDelay(
            [this, open = open_] {
              if (*open) {
                downstream_->sendAbort();
              }
            },
            static_cast<uint32_t>(response.resetAfter->count()));
      }
      uint32_t delayMs = 0;
      for (auto& body : response.later) {
        delayMs += static_cast<uint32_t>(response.laterEvery.count());
        folly::EventBaseManager::get()->getEventBase()->runAfterDelay(
            [this, open = open_, body = std::move(body)]() mutable {
              if (*open) {
                proxygen::ResponseBuilder(downstream_)
                    .body(std::move(body))
                    .send();
              }
            },
            delayMs);
      }
    }

    FakeServer& server_;
    // False once the handler is gone.
    const std::shared_ptr<bool> open_ = std::make_shared<bool>(true);
  };

  class HandlerFactory : public proxygen::RequestHandlerFactory {
   public:
    explicit HandlerFactory(FakeServer* server) : server_(*server) {}

    void onServerStart(folly::EventBase*) noexcept override {}

    void onServerStop() noexcept override {}

    proxygen::RequestHandler* onRequest(
        proxygen::RequestHandler*, proxygen::HTTPMessage*) noexcept override {
      return new Handler(server_);
    }

   private:
    FakeServer& server_;
  };

  folly::Synchronized<Response> next_;
  folly::Synchronized<std::unique_ptr<proxygen::HTTPMessage>> request_;
  folly::Synchronized<std::string> requestBody_;
  std::unique_ptr<proxygen::ScopedHTTPServer> server_;
};

// A stream response: the stream header and `body`, ended unless `end` is
// false.
FakeServer::Response streamResponse(
    std::unique_ptr<folly::IOBuf> body, bool end = true) {
  FakeServer::Response response;
  response.body = std::move(body);
  response.end = end;
  return response;
}

// A response without the stream header.
FakeServer::Response singleResponse(
    uint16_t status, std::unique_ptr<folly::IOBuf> body = nullptr) {
  FakeServer::Response response;
  response.status = status;
  response.stream = false;
  response.body = std::move(body);
  return response;
}

template <typename T>
folly::coro::movable_task<std::optional<T>> nextWithin(
    folly::coro::AsyncGenerator<T&&>& gen) {
  auto item = co_await folly::coro::timeout(gen.next(), kWait);
  if (!item) {
    co_return std::nullopt;
  }
  co_return std::move(*item);
}

// Every frame arrives at once: the client hands them out as the consumer's
// credits allow.
CO_TEST(HTTP2StreamClientTest, ReceivesTheStream) {
  FakeServer server;
  server.respond(streamResponse(concat(
      firstResponseFrame(),
      itemFrame(1),
      itemFrame(2),
      itemFrame(3),
      completeFrame())));
  auto client = server.makeClient();

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 1, 4)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{1, 2, 3}));
}

// The request is a single request with `rpckind: 4`, ended at once: the
// stream needs nothing more from the client.
CO_TEST(HTTP2StreamClientTest, SendsTheRequestAsASingleRequest) {
  FakeServer server;
  server.respond(streamResponse(firstResponseFrame(), /* end = */ false));
  auto client = server.makeClient();

  auto stream = co_await client->co_range(1, 2);

  EXPECT_TRUE(server.requestEnded.try_wait_for(kWait));
  EXPECT_EQ(server.requestHeader("rpckind"), "4");
  EXPECT_NE(server.requestBody().find("range"), std::string::npos);
}

// Frames that wait for the consumer's credits leave the rest of the response
// in HTTP/2 flow control, which holds the server back.
CO_TEST(HTTP2StreamClientTest, StopsReadingWhileTheConsumerHasNoCredits) {
  FakeServer server;
  folly::IOBufQueue body;
  body.append(firstResponseFrame());
  for (int32_t i = 0; i < 1000; ++i) {
    body.append(itemFrame(i));
  }
  server.respond(streamResponse(body.move(), /* end = */ false));
  auto client = server.makeClient(/* window = */ 1024);

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 0, 1000)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 0);
  co_await folly::coro::sleep(300ms);
  EXPECT_TRUE(server.egressPaused.load(std::memory_order_relaxed));

  for (int32_t i = 1; i < 1000; ++i) {
    CO_ASSERT_EQ(co_await nextWithin(gen), i);
  }
}

// With the default windows, streams the consumer stops reading hold only their
// own stream windows: other calls on the connection still get their responses.
CO_TEST(HTTP2StreamClientTest, StalledStreamsLeaveRoomForOtherCalls) {
  FakeServer server;
  auto client = server.makeClient();
  RpcOptions options;
  options.setChunkBufferSize(1);
  std::vector<ClientBufferedStream<int32_t>> stalled;
  for (int32_t s = 0; s < 2; ++s) {
    // Several stream windows of items: the server keeps the window full.
    folly::IOBufQueue body;
    body.append(firstResponseFrame());
    for (int32_t i = 0; i < 8; ++i) {
      body.append(largeItemFrame(32 << 10));
    }
    server.respond(streamResponse(body.move(), /* end = */ false));
    stalled.push_back(co_await client->co_range(options, 0, 0));
  }
  co_await folly::coro::sleep(300ms);

  server.respond(streamResponse(concat(firstResponseFrame(), completeFrame())));
  auto gen = (co_await folly::coro::timeout(client->co_range(0, 0), kWait))
                 .toAsyncGenerator();
  EXPECT_FALSE((co_await nextWithin(gen)).has_value());
}

// The request timeout covers only the first response: a stream can be quiet
// for longer.
CO_TEST(HTTP2StreamClientTest, QuietStreamOutlivesTheRequestTimeout) {
  FakeServer server;
  auto response = streamResponse(firstResponseFrame(), /* end = */ false);
  response.later.push_back(itemFrame(1));
  response.later.push_back(completeFrame());
  response.laterEvery = 600ms;
  server.respond(std::move(response));
  auto client = server.makeClient();

  RpcOptions options;
  options.setTimeout(300ms);
  auto gen = (co_await client->co_range(options, 1, 2)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 1);
  EXPECT_FALSE((co_await nextWithin(gen)).has_value());
}

CO_TEST(HTTP2StreamClientTest, RequestTimeoutCoversTheFirstResponse) {
  FakeServer server;
  auto response = streamResponse(firstResponseFrame(), /* end = */ false);
  response.delay = 1s;
  server.respond(std::move(response));
  auto client = server.makeClient();

  RpcOptions options;
  options.setTimeout(300ms);
  try {
    co_await client->co_range(options, 1, 2);
    ADD_FAILURE() << "expected a timeout";
  } catch (const TTransportException& ex) {
    EXPECT_EQ(ex.getType(), TTransportException::TIMED_OUT);
  }
}

// A server that does not stream answers with a single response.
CO_TEST(HTTP2StreamClientTest, SingleResponseIsTheResult) {
  FakeServer server;
  server.respond(singleResponse(200, exceptionReply("no stream")));
  auto client = server.makeClient();

  EXPECT_THROW(co_await client->co_range(0, 1), TApplicationException);
}

CO_TEST(HTTP2StreamClientTest, ErrorStatusFailsTheCall) {
  FakeServer server;
  server.respond(singleResponse(503));
  auto client = server.makeClient();

  EXPECT_THROW(co_await client->co_range(0, 1), TTransportException);
}

CO_TEST(HTTP2StreamClientTest, RpcErrorEndsTheStream) {
  FakeServer server;
  server.respond(streamResponse(
      concat(firstResponseFrame(), itemFrame(1), rpcErrorFrame("boom"))));
  auto client = server.makeClient();

  auto gen = (co_await client->co_range(1, 2)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 1);
  try {
    co_await nextWithin(gen);
    ADD_FAILURE() << "expected the stream to fail";
  } catch (const TApplicationException& ex) {
    EXPECT_NE(std::string_view(ex.what()).find("boom"), std::string_view::npos)
        << ex.what();
  }
}

CO_TEST(HTTP2StreamClientTest, ResponseThatEndsBeforeTheStreamFails) {
  FakeServer server;
  server.respond(streamResponse(concat(firstResponseFrame(), itemFrame(1))));
  auto client = server.makeClient();

  auto gen = (co_await client->co_range(1, 2)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 1);
  EXPECT_THROW(co_await nextWithin(gen), TTransportException);
}

// Once the last frame has arrived, the stream's outcome is decided: a reset
// that comes later loses none of the frames still waiting for credits.
CO_TEST(HTTP2StreamClientTest, ResetAfterTheLastFrameLosesNothing) {
  FakeServer server;
  auto response = streamResponse(
      concat(
          firstResponseFrame(),
          itemFrame(1),
          itemFrame(2),
          itemFrame(3),
          completeFrame()),
      /* end = */ false);
  response.resetAfter = 50ms;
  server.respond(std::move(response));
  auto client = server.makeClient();

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 1, 4)).toAsyncGenerator();
  // The reset arrives while items 2 and 3 wait for credits.
  co_await folly::coro::sleep(300ms);
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }
  EXPECT_EQ(received, (std::vector<int32_t>{1, 2, 3}));
}

// A response that stays open after the stream's last frame is reset, here
// once the consumer has read the frames that waited for credits.
CO_TEST(HTTP2StreamClientTest, ResponseLeftOpenAfterTheLastFrameIsReset) {
  FakeServer server;
  server.respond(streamResponse(
      concat(firstResponseFrame(), itemFrame(1), itemFrame(2), completeFrame()),
      /* end = */ false));
  auto client = server.makeClient();

  RpcOptions options;
  options.setChunkBufferSize(1);
  auto gen = (co_await client->co_range(options, 1, 3)).toAsyncGenerator();
  std::vector<int32_t> received;
  while (auto item = co_await nextWithin(gen)) {
    received.push_back(*item);
  }

  EXPECT_EQ(received, (std::vector<int32_t>{1, 2}));
  EXPECT_TRUE(server.reset.try_wait_for(kWait));
}

CO_TEST(HTTP2StreamClientTest, StreamWithoutAFirstResponseFails) {
  FakeServer server;
  server.respond(streamResponse(concat(itemFrame(1), completeFrame())));
  auto client = server.makeClient();

  EXPECT_THROW(co_await client->co_range(1, 2), TTransportException);
}

CO_TEST(HTTP2StreamClientTest, UnexpectedFrameFailsAndResetsTheStream) {
  FakeServer server;
  server.respond(streamResponse(
      concat(firstResponseFrame(), itemFrame(1), firstResponseFrame()),
      /* end = */ false));
  auto client = server.makeClient();

  auto gen = (co_await client->co_range(1, 2)).toAsyncGenerator();
  try {
    while (co_await nextWithin(gen)) {
    }
    ADD_FAILURE() << "expected the stream to fail";
  } catch (const TTransportException& ex) {
    EXPECT_EQ(ex.getType(), TTransportException::CORRUPTED_DATA);
  }
  EXPECT_TRUE(server.reset.try_wait_for(kWait));
}

CO_TEST(HTTP2StreamClientTest, CancelResetsTheStream) {
  FakeServer server;
  server.respond(streamResponse(
      concat(firstResponseFrame(), itemFrame(1)), /* end = */ false));
  auto client = server.makeClient();

  {
    auto gen = (co_await client->co_range(1, 2)).toAsyncGenerator();
    EXPECT_EQ(co_await nextWithin(gen), 1);
  }

  EXPECT_TRUE(server.reset.try_wait_for(kWait));
}

CO_TEST(HTTP2StreamClientTest, ReceivesStreamHeaders) {
  FakeServer server;
  server.respond(streamResponse(concat(
      firstResponseFrame(),
      unorderedHeaderFrame("u"),
      orderedHeaderFrame("o"),
      itemFrame(1),
      completeFrame())));
  auto client = server.makeClient();

  using Stream = ClientBufferedStream<int32_t>;
  auto stream = co_await client->co_range(1, 2);
  auto gen = std::move(stream).toAsyncGeneratorWithHeader();
  std::vector<std::string> received;
  while (auto message = co_await folly::coro::timeout(gen.next(), kWait)) {
    auto&& variant = *message;
    if (auto* item = std::get_if<int32_t>(&variant)) {
      received.push_back("item " + std::to_string(*item));
    } else if (auto* ordered = std::get_if<Stream::OrderedHeader>(&variant)) {
      received.push_back(
          "ordered " + ordered->metadata.otherMetadata()->at("k"));
    } else if (
        auto* unordered = std::get_if<Stream::UnorderedHeader>(&variant)) {
      received.push_back(
          "unordered " + unordered->metadata.otherMetadata()->at("k"));
    }
  }
  EXPECT_EQ(
      received,
      (std::vector<std::string>{"unordered u", "ordered o", "item 1"}));
}

// As on Rocket, a chunk timeout also cancels the server stream.
CO_TEST(HTTP2StreamClientTest, ChunkTimeout) {
  FakeServer server;
  server.respond(streamResponse(
      concat(firstResponseFrame(), itemFrame(1)), /* end = */ false));
  auto client = server.makeClient();

  RpcOptions options;
  options.setChunkTimeout(300ms);
  auto gen = (co_await client->co_range(options, 1, 3)).toAsyncGenerator();
  EXPECT_EQ(co_await nextWithin(gen), 1);
  try {
    co_await nextWithin(gen);
    ADD_FAILURE() << "expected a chunk timeout";
  } catch (const TTransportException& ex) {
    EXPECT_EQ(ex.getType(), TTransportException::TIMED_OUT);
    EXPECT_EQ(std::string(ex.what()), "stream chunk timeout after 300 ms.");
  }
  EXPECT_TRUE(server.reset.try_wait_for(kWait));
}

// Only an item restarts the chunk timeout, as on Rocket: other data, here
// unordered headers, does not.
CO_TEST(HTTP2StreamClientTest, OnlyItemsRestartTheChunkTimeout) {
  FakeServer server;
  auto response = streamResponse(firstResponseFrame(), /* end = */ false);
  for (int i = 0; i < 30; ++i) {
    response.later.push_back(unorderedHeaderFrame("u"));
  }
  server.respond(std::move(response));
  auto client = server.makeClient();

  RpcOptions options;
  options.setChunkTimeout(300ms);
  auto gen = (co_await client->co_range(options, 1, 3)).toAsyncGenerator();
  const auto start = std::chrono::steady_clock::now();
  try {
    co_await nextWithin(gen);
    ADD_FAILURE() << "expected a chunk timeout";
  } catch (const TTransportException& ex) {
    EXPECT_EQ(std::string(ex.what()), "stream chunk timeout after 300 ms.");
  }
  // The headers go on for 3 s.
  EXPECT_LT(std::chrono::steady_clock::now() - start, 2s);
}

CO_TEST(HTTP2StreamClientTest, FirstChunkTimeout) {
  FakeServer server;
  server.respond(streamResponse(firstResponseFrame(), /* end = */ false));
  auto client = server.makeClient();

  RpcOptions options;
  options.setFirstChunkTimeout(300ms);
  options.setChunkTimeout(10s);
  auto gen = (co_await client->co_range(options, 1, 3)).toAsyncGenerator();
  try {
    co_await nextWithin(gen);
    ADD_FAILURE() << "expected a first chunk timeout";
  } catch (const TTransportException& ex) {
    EXPECT_EQ(
        std::string(ex.what()), "stream first chunk timeout after 300 ms.");
  }
}

} // namespace
} // namespace apache::thrift
