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

// The server side of streams over HTTP/2, seen from a raw HTTP/2 client.

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/coro/Error.h>
#include <folly/coro/Sleep.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/synchronization/Baton.h>
#include <proxygen/lib/http/codec/HTTP2Codec.h>
#include <proxygen/lib/http/session/HTTPUpstreamSession.h>
#include <thrift/lib/cpp/EventHandlerBase.h>
#include <thrift/lib/cpp/TProcessorEventHandler.h>
#include <thrift/lib/cpp/util/EnumUtils.h>
#include <thrift/lib/cpp2/Flags.h>
#include <thrift/lib/cpp2/async/HTTPStreamFraming.h>
#include <thrift/lib/cpp2/protocol/BinaryProtocol.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/test/e2e/E2ETestFixture.h>
#include <thrift/lib/cpp2/test/e2e/HTTP2TestConfig.h>
#include <thrift/lib/cpp2/test/e2e/gen-cpp2/TestStreamE2EService.h>
#include <thrift/lib/cpp2/transport/http2/common/StreamingRpcChannel.h>

using namespace std::chrono_literals;

namespace apache::thrift {
namespace {

namespace http_stream = detail::http_stream;
using detail::test::StreamDeclaredException;
using detail::test::TestStreamE2EService;

constexpr auto kWait = 10s;

// The binary request envelope of `method(from, to)`.
std::unique_ptr<folly::IOBuf> request(
    const std::string& method, int32_t from, int32_t to) {
  folly::IOBufQueue queue;
  BinaryProtocolWriter writer;
  writer.setOutput(&queue);
  writer.writeMessageBegin(method, MessageType::T_CALL, 0);
  writer.writeStructBegin("");
  writer.writeFieldBegin("from", protocol::T_I32, 1);
  writer.writeI32(from);
  writer.writeFieldEnd();
  writer.writeFieldBegin("to", protocol::T_I32, 2);
  writer.writeI32(to);
  writer.writeFieldEnd();
  writer.writeFieldStop();
  writer.writeStructEnd();
  writer.writeMessageEnd();
  return queue.move();
}

// The method name and message type of a binary or compact envelope.
std::pair<std::string, MessageType> readEnvelope(const folly::IOBuf& envelope) {
  std::string name;
  MessageType type;
  int32_t seqid;
  if (!envelope.empty() && envelope.data()[0] == 0x82) {
    CompactProtocolReader reader;
    reader.setInput(&envelope);
    reader.readMessageBegin(name, type, seqid);
  } else {
    BinaryProtocolReader reader;
    reader.setInput(&envelope);
    reader.readMessageBegin(name, type, seqid);
  }
  return {name, type};
}

MessageType messageType(const folly::IOBuf& envelope) {
  return readEnvelope(envelope).second;
}

// A stream item: the result struct with the i32 in field 0.
std::string describeItem(const folly::IOBuf& payload) {
  BinaryProtocolReader reader;
  reader.setInput(&payload);
  std::string name;
  protocol::TType type;
  int16_t id;
  reader.readStructBegin(name);
  reader.readFieldBegin(name, type, id);
  if (type != protocol::T_I32 || id != 0) {
    return "bad item";
  }
  int32_t item;
  reader.readI32(item);
  return "item " + std::to_string(item);
}

std::string describe(http_stream::Frame& frame) {
  switch (frame.type) {
    case http_stream::FrameType::FIRST_RESPONSE:
      return "first response";
    case http_stream::FrameType::PAYLOAD: {
      auto payload = http_stream::decodePayload(std::move(frame.body));
      return payload.payload->empty() ? "ordered header"
                                      : describeItem(*payload.payload);
    }
    case http_stream::FrameType::COMPLETE:
      return "complete";
    case http_stream::FrameType::ERROR:
      return "error";
    case http_stream::FrameType::RPC_ERROR:
      return "rpc error " +
          util::enumNameSafe(*CompactSerializer::deserialize<StreamRpcError>(
                                  frame.body.get())
                                  .code());
    case http_stream::FrameType::HEADERS:
      return "headers";
    default:
      return "unknown frame";
  }
}

// A raw HTTP/2 client on the test thread: sends one stream request and
// records the response as it arrives.
class RawStreamClient : public proxygen::HTTPTransactionHandler,
                        private proxygen::HTTPSessionBase::InfoCallback {
 public:
  explicit RawStreamClient(
      const folly::SocketAddress& address, size_t window = 64 << 10) {
    auto socket = folly::AsyncSocket::newSocket(&evb_, address);
    folly::SocketAddress localAddress;
    socket->getLocalAddress(&localAddress);
    session_ = new proxygen::HTTPUpstreamSession(
        proxygen::WheelTimerInstance(kWait, &evb_),
        std::move(socket),
        localAddress,
        address,
        std::make_unique<proxygen::HTTP2Codec>(
            proxygen::TransportDirection::UPSTREAM),
        wangle::TransportInfo(),
        this);
    session_->setFlowControl(window, window, 10 << 20);
  }

  ~RawStreamClient() override {
    if (session_) {
      session_->dropConnection();
    }
  }

  // Sends one stream request.
  void start(const std::string& method, int32_t from, int32_t to) {
    startWithBody(request(method, from, to));
    endRequest();
  }

  // Request headers only: the body comes with sendBody.
  void startWithoutBody() { sendHeaders(/* kindHeaders = */ 1); }

  // Request headers, the rpc kind in `kindHeaders` headers, and `body` as the
  // start of the request body.
  void startWithBody(std::unique_ptr<folly::IOBuf> body, int kindHeaders = 1) {
    sendHeaders(kindHeaders);
    send(std::move(body));
  }

  // More of the request body.
  void sendBody(std::unique_ptr<folly::IOBuf> body) { send(std::move(body)); }

  void endRequest() { txn_->sendEOM(); }

  // Leaves the response unread: HTTP/2 flow control then holds the server
  // back.
  void stopReading() { txn_->pauseIngress(); }

  void resumeReading() { txn_->resumeIngress(); }

  void reset() { txn_->sendAbort(); }

  // Runs the event base until `done()`, for up to kWait.
  bool runUntil(const std::function<bool()>& done) {
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (!done()) {
      if (std::chrono::steady_clock::now() >= deadline) {
        return false;
      }
      runFor(10ms);
    }
    return true;
  }

  void runFor(std::chrono::milliseconds duration) {
    bool elapsed = false;
    evb_.runAfterDelay(
        [&] { elapsed = true; }, static_cast<uint32_t>(duration.count()));
    while (!elapsed) {
      evb_.loopOnce();
    }
  }

  const proxygen::HTTPMessage& response() const { return *response_; }

  bool isStream() const {
    return response_ &&
        response_->getHeaders().getSingleOrEmpty(http_stream::kHeader) ==
        http_stream::kVersion;
  }

  // The frames received, described.
  const std::vector<std::string>& frames() const { return frames_; }

  // The body of a single response.
  const folly::IOBuf& body() {
    body_.gather(body_.chainLength());
    return *body_.front();
  }

  bool ended() const { return ended_; }

  bool closed() const { return closed_; }

 private:
  void sendHeaders(int kindHeaders) {
    txn_ = session_->newTransaction(this);
    proxygen::HTTPMessage message;
    message.setMethod(proxygen::HTTPMethod::POST);
    message.setURL("/");
    auto& headers = message.getHeaders();
    headers.set(proxygen::HTTP_HEADER_HOST, "localhost");
    headers.set(proxygen::HTTP_HEADER_CONTENT_TYPE, "application/x-thrift");
    for (int i = 0; i < kindHeaders; ++i) {
      headers.add("rpckind", "4");
    }
    txn_->sendHeaders(message);
  }

  void send(std::unique_ptr<folly::IOBuf> body) {
    if (txn_) {
      txn_->sendBody(std::move(body));
    }
  }

  void setTransaction(proxygen::HTTPTransaction* txn) noexcept override {
    txn_ = txn;
  }

  void detachTransaction() noexcept override {
    txn_ = nullptr;
    closed_ = true;
  }

  void onHeadersComplete(
      std::unique_ptr<proxygen::HTTPMessage> message) noexcept override {
    response_ = std::move(message);
  }

  void onBody(std::unique_ptr<folly::IOBuf> chain) noexcept override {
    body_.append(std::move(chain));
    if (!isStream()) {
      return;
    }
    try {
      while (auto frame = http_stream::popFrame(body_)) {
        frames_.push_back(describe(*frame));
      }
    } catch (const std::exception& ex) {
      frames_.push_back(std::string("bad frame: ") + ex.what());
    }
  }

  void onTrailers(std::unique_ptr<proxygen::HTTPHeaders>) noexcept override {}

  void onEOM() noexcept override { ended_ = true; }

  void onError(const proxygen::HTTPException&) noexcept override {}

  void onEgressPaused() noexcept override {}

  void onEgressResumed() noexcept override {}

  // The session destroys itself when the server closes the connection.
  void onDestroy(const proxygen::HTTPSessionBase&) override {
    session_ = nullptr;
  }

  folly::EventBase evb_;
  proxygen::HTTPUpstreamSession* session_;
  proxygen::HTTPTransaction* txn_{nullptr};
  std::unique_ptr<proxygen::HTTPMessage> response_;
  folly::IOBufQueue body_{folly::IOBufQueue::cacheChainLength()};
  std::vector<std::string> frames_;
  bool ended_{false};
  bool closed_{false};
};

class HTTP2StreamServerTest : public test::E2ETestFixture {
 protected:
  void serve(
      std::shared_ptr<AsyncProcessorFactory> handler,
      std::chrono::milliseconds streamExpireTime = 0ms) {
    auto config = test::http2TestConfig(std::move(handler));
    config.serverConfigCb = [configure = std::move(config.serverConfigCb),
                             streamExpireTime](ThriftServer& server) mutable {
      configure(server);
      server.setStreamExpireTime(streamExpireTime);
    };
    testConfig(std::move(config));
  }

  folly::SocketAddress address() { return getThriftServer().getAddress(); }
};

// Produces `from` up to `to`, or without end for `to` 0. Counts the items it
// produced, and posts `stopped` once it stops.
struct RangeHandler : ServiceHandler<TestStreamE2EService> {
  std::atomic<int32_t> produced{0};
  folly::Baton<> stopped;
  ServerStream<int32_t> range(int32_t from, int32_t to) override {
    SCOPE_EXIT {
      stopped.post();
    };
    for (int32_t i = from; to == 0 || i < to; ++i) {
      produced.fetch_add(1, std::memory_order_relaxed);
      co_yield int32_t(i);
    }
  }
};

// Publishes `from` up to `to` and completes, before the client subscribes.
struct PublisherHandler : ServiceHandler<TestStreamE2EService> {
  ServerStream<int32_t> publisherRange(int32_t from, int32_t to) override {
    auto [stream, publisher] = ServerStream<int32_t>::createPublisher([] {});
    for (int32_t i = from; i < to; ++i) {
      publisher.next(i);
    }
    std::move(publisher).complete();
    return std::move(stream);
  }
};

TEST_F(HTTP2StreamServerTest, StreamIsSentAsFrames) {
  serve(std::make_shared<RangeHandler>());
  RawStreamClient client(address());
  client.start("range", 1, 4);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(client.response().getStatusCode(), 200);
  EXPECT_TRUE(client.isStream());
  EXPECT_EQ(
      client.frames(),
      (std::vector<std::string>{
          "first response", "item 1", "item 2", "item 3", "complete"}));
}

TEST_F(HTTP2StreamServerTest, ResponseHeadersComeWithTheFirstResponse) {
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
  RawStreamClient client(address());
  client.start("range", 0, 1);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(
      client.response().getHeaders().getSingleOrEmpty("x-stream-test"),
      "hello");
}

TEST_F(HTTP2StreamServerTest, HandlerErrorIsASingleResponse) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::coro::movable_task<ServerStream<int32_t>> co_range(
        int32_t, int32_t) override {
      co_yield folly::coro::co_error(std::runtime_error{"no stream for you"});
    }
  };
  serve(std::make_shared<Handler>());
  RawStreamClient client(address());
  client.start("range", 0, 1);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_FALSE(client.isStream());
  EXPECT_EQ(messageType(client.body()), MessageType::T_EXCEPTION);
}

// A stream request that cannot be decoded gets an error reply, as a single
// request does.
TEST_F(HTTP2StreamServerTest, UndecodableRequestGetsAnErrorReply) {
  serve(std::make_shared<RangeHandler>());
  std::vector<std::unique_ptr<folly::IOBuf>> bodies;
  bodies.push_back(folly::IOBuf::create(0));
  bodies.push_back(folly::IOBuf::copyBuffer("not an envelope"));
  for (auto& body : bodies) {
    RawStreamClient client(address());
    client.startWithBody(std::move(body));
    client.endRequest();

    ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
    EXPECT_FALSE(client.isStream());
    EXPECT_EQ(messageType(client.body()), MessageType::T_EXCEPTION);
  }
}

// A request with its kind in two headers is not a stream request: the regular
// channel answers kind 4 with an error, as before streams.
TEST_F(HTTP2StreamServerTest, RepeatedStreamKindIsNotAStream) {
  serve(std::make_shared<RangeHandler>());
  RawStreamClient client(address());
  client.startWithBody(request("range", 0, 1), /* kindHeaders = */ 2);
  client.endRequest();

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_FALSE(client.isStream());
  EXPECT_EQ(messageType(client.body()), MessageType::T_EXCEPTION);
}

TEST_F(HTTP2StreamServerTest, UnknownMethodIsASingleResponse) {
  serve(std::make_shared<RangeHandler>());
  RawStreamClient client(address());
  client.start("noSuchMethod", 0, 1);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_FALSE(client.isStream());
  EXPECT_EQ(messageType(client.body()), MessageType::T_EXCEPTION);
}

TEST_F(HTTP2StreamServerTest, StreamErrorEndsTheStream) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> canThrow(int32_t from, int32_t) override {
      co_yield int32_t(from);
      StreamDeclaredException ex;
      ex.message() = "declared";
      throw ex;
    }
  };
  serve(std::make_shared<Handler>());
  RawStreamClient client(address());
  client.start("canThrow", 0, 1);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(
      client.frames(),
      (std::vector<std::string>{"first response", "item 0", "error"}));
}

TEST_F(HTTP2StreamServerTest, ResetCancelsTheStream) {
  auto handler = std::make_shared<RangeHandler>();
  serve(handler);
  RawStreamClient client(address());
  client.start("range", 0, 0);
  ASSERT_TRUE(client.runUntil([&] { return client.frames().size() > 1; }));

  client.reset();

  EXPECT_TRUE(client.runUntil([&] { return handler->stopped.ready(); }));
}

// How each stream ended, as stream event handlers hear it.
class StreamEndRecorder : public TProcessorEventHandler {
 public:
  struct Ends {
    std::atomic<int32_t> subscribed{0};
    folly::Synchronized<std::vector<details::STREAM_ENDING_TYPES>> ended;
    // Requests whose context is gone.
    std::atomic<int32_t> freed{0};
  };

  explicit StreamEndRecorder(std::shared_ptr<Ends> ends)
      : TProcessorEventHandler(std::make_unique<Events>(ends)),
        ends_(std::move(ends)) {}

  void* getContext(std::string_view, server::TConnectionContext*) override {
    return ends_.get();
  }

  void freeContext(void*, std::string_view) override {
    ends_->freed.fetch_add(1, std::memory_order_relaxed);
  }

 private:
  struct Events : StreamEventHandler {
    explicit Events(std::shared_ptr<Ends> ends) : ends_(std::move(ends)) {}
    void onStreamSubscribe(void*, const StreamContext&) override {
      ends_->subscribed.fetch_add(1, std::memory_order_relaxed);
    }
    void onStreamFinally(
        void*, details::STREAM_ENDING_TYPES endReason) override {
      ends_->ended.wlock()->push_back(endReason);
    }
    const std::shared_ptr<Ends> ends_;
  };

  const std::shared_ptr<Ends> ends_;
};

// As on Rocket, stream event handlers hear how each stream ended.
TEST_F(HTTP2StreamServerTest, EventHandlersHearHowStreamsEnd) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; to == 0 || i < to; ++i) {
        co_yield int32_t(i);
      }
    }
    ServerStream<int32_t> canThrow(int32_t from, int32_t) override {
      co_yield int32_t(from);
      throw StreamDeclaredException();
    }
  };
  auto ends = std::make_shared<StreamEndRecorder::Ends>();
  auto recorder = std::make_shared<StreamEndRecorder>(ends);
  TProcessorBase::addProcessorEventHandler_deprecated(recorder);
  SCOPE_EXIT {
    TProcessorBase::removeProcessorEventHandler(recorder);
  };
  serve(std::make_shared<Handler>());
  const auto endedCount = [&] { return ends->ended.rlock()->size(); };

  RawStreamClient completed(address());
  completed.start("range", 1, 3);
  ASSERT_TRUE(completed.runUntil([&] { return endedCount() == 1; }));
  RawStreamClient failed(address());
  failed.start("canThrow", 0, 1);
  ASSERT_TRUE(failed.runUntil([&] { return endedCount() == 2; }));
  RawStreamClient cancelled(address());
  cancelled.start("range", 0, 0);
  ASSERT_TRUE(
      cancelled.runUntil([&] { return cancelled.frames().size() > 1; }));
  cancelled.reset();
  ASSERT_TRUE(cancelled.runUntil([&] { return endedCount() == 3; }));

  EXPECT_EQ(
      *ends->ended.rlock(),
      (std::vector<details::STREAM_ENDING_TYPES>{
          details::STREAM_ENDING_TYPES::COMPLETE,
          details::STREAM_ENDING_TYPES::ERROR,
          details::STREAM_ENDING_TYPES::CANCEL}));
  EXPECT_EQ(ends->subscribed.load(std::memory_order_relaxed), 3);
}

TEST_F(HTTP2StreamServerTest, FinishedStreamIsFreedWhenItCloses) {
  auto ends = std::make_shared<StreamEndRecorder::Ends>();
  auto recorder = std::make_shared<StreamEndRecorder>(ends);
  TProcessorBase::addProcessorEventHandler_deprecated(recorder);
  SCOPE_EXIT {
    TProcessorBase::removeProcessorEventHandler(recorder);
  };
  serve(std::make_shared<RangeHandler>());
  RawStreamClient client(address());
  client.start("range", 1, 2);
  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));

  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(client.runUntil(
      [&] { return ends->freed.load(std::memory_order_relaxed) == 1; }));
  // Not at the next stop check, a second after the first response.
  EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);
}

// The server stream waits while HTTP/2 flow control holds the response back,
// longer than the session's idle timeout.
TEST_F(HTTP2StreamServerTest, ServerWaitsWhileTheClientDoesNotRead) {
  auto handler = std::make_shared<RangeHandler>();
  serve(handler);
  RawStreamClient client(address(), /* window = */ 1024);
  client.start("range", 0, 0);
  client.stopReading();
  client.runFor(1500ms);
  const auto produced = handler->produced.load(std::memory_order_relaxed);
  EXPECT_LT(produced, 1000);

  client.resumeReading();

  EXPECT_TRUE(client.runUntil([&] {
    return handler->produced.load(std::memory_order_relaxed) > produced + 1000;
  }));
}

// A paused stream produces only the credits the flag gives it.
TEST_F(HTTP2StreamServerTest, CreditsFlagBoundsAPausedStream) {
  THRIFT_FLAG_SET_MOCK(h2_stream_server_credits, 3);
  SCOPE_EXIT {
    THRIFT_FLAG_UNMOCK(h2_stream_server_credits);
  };
  auto handler = std::make_shared<RangeHandler>();
  serve(handler);
  RawStreamClient client(address(), /* window = */ 16);
  client.start("range", 0, 0);
  client.stopReading();

  client.runFor(300ms);

  EXPECT_EQ(handler->produced.load(std::memory_order_relaxed), 3);
}

// The request has ended, so proxygen's idle timeout runs only while egress
// waits for the client.
TEST_F(HTTP2StreamServerTest, QuietHandlerIsNotCut) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t to) override {
      for (int32_t i = from; i < to; ++i) {
        co_await folly::coro::sleep(700ms);
        co_yield int32_t(i);
      }
    }
  };
  serve(std::make_shared<Handler>(), /* streamExpireTime = */ 300ms);
  RawStreamClient client(address());
  client.start("range", 0, 2);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(
      client.frames(),
      (std::vector<std::string>{
          "first response", "item 0", "item 1", "complete"}));
}

// A client that stops reading is reset after the stream expire time.
TEST_F(HTTP2StreamServerTest, StalledClientIsCutAfterTheStreamExpireTime) {
  auto handler = std::make_shared<RangeHandler>();
  serve(handler, /* streamExpireTime = */ 300ms);
  RawStreamClient client(address(), /* window = */ 1024);
  client.start("range", 0, 0);

  client.stopReading();

  EXPECT_TRUE(client.runUntil([&] { return handler->stopped.ready(); }));
  EXPECT_TRUE(client.runUntil([&] { return client.closed(); }));
}

// As on Rocket, event handlers hear an expire-time cut as an error.
TEST_F(HTTP2StreamServerTest, ExpireTimeCutIsAnErrorToEventHandlers) {
  auto ends = std::make_shared<StreamEndRecorder::Ends>();
  auto recorder = std::make_shared<StreamEndRecorder>(ends);
  TProcessorBase::addProcessorEventHandler_deprecated(recorder);
  SCOPE_EXIT {
    TProcessorBase::removeProcessorEventHandler(recorder);
  };
  serve(std::make_shared<RangeHandler>(), /* streamExpireTime = */ 300ms);
  RawStreamClient client(address(), /* window = */ 1024);
  client.start("range", 0, 0);

  client.stopReading();

  ASSERT_TRUE(client.runUntil([&] { return !ends->ended.rlock()->empty(); }));
  EXPECT_EQ(
      *ends->ended.rlock(),
      (std::vector<details::STREAM_ENDING_TYPES>{
          details::STREAM_ENDING_TYPES::ERROR}));
}

TEST_F(HTTP2StreamServerTest, StreamHeadersAreFrames) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    ServerStream<int32_t> range(int32_t from, int32_t) override {
      return headersThenItem(from);
    }
    static folly::coro::AsyncGenerator<ServerStream<int32_t>::MessageVariant&&>
    headersThenItem(int32_t item) {
      co_yield ServerStream<int32_t>::MessageVariant{
          ServerStream<int32_t>::UnorderedHeader{{{"k", "v"}}}};
      co_yield ServerStream<int32_t>::MessageVariant{
          ServerStream<int32_t>::OrderedHeader{{{"k", "v"}}}};
      co_yield ServerStream<int32_t>::MessageVariant{item};
    }
  };
  serve(std::make_shared<Handler>());
  RawStreamClient client(address());
  client.start("range", 0, 1);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(
      client.frames(),
      (std::vector<std::string>{
          "first response",
          "headers",
          "ordered header",
          "item 0",
          "complete"}));
}

// A publisher hands its items over inside the calls that grant credits.
TEST_F(HTTP2StreamServerTest, PublisherStream) {
  serve(std::make_shared<PublisherHandler>());
  RawStreamClient client(address());
  client.start("publisherRange", 0, 3);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(
      client.frames(),
      (std::vector<std::string>{
          "first response", "item 0", "item 1", "item 2", "complete"}));
}

// Items sent while the client does not read hold their credits until it reads
// again.
TEST_F(HTTP2StreamServerTest, PublisherStreamWaitsWhileTheClientDoesNotRead) {
  serve(std::make_shared<PublisherHandler>());
  RawStreamClient client(address(), /* window = */ 1024);
  client.start("publisherRange", 0, 2000);
  client.stopReading();
  client.runFor(300ms);

  client.resumeReading();

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(client.frames().size(), 2002);
  EXPECT_EQ(client.frames().back(), "complete");
}

// The request has ended, so the session's idle timeout does not run while the
// handler does.
TEST_F(HTTP2StreamServerTest, HandlerSlowerThanTheIdleTimeout) {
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
  RawStreamClient client(address());
  client.start("range", 7, 8);

  ASSERT_TRUE(client.runUntil([&] { return client.ended(); }));
  EXPECT_EQ(
      client.frames(),
      (std::vector<std::string>{"first response", "item 7", "complete"}));
}

// A client that ends its request and stops reading a single response is reset.
TEST_F(HTTP2StreamServerTest, ClientThatStopsReadingAnErrorIsReset) {
  struct Handler : ServiceHandler<TestStreamE2EService> {
    folly::coro::movable_task<ServerStream<int32_t>> co_range(
        int32_t, int32_t) override {
      co_yield folly::coro::co_error(
          std::runtime_error{std::string(10'000, 'x')});
    }
  };
  serve(std::make_shared<Handler>());
  RawStreamClient client(address(), /* window = */ 1024);
  client.start("range", 0, 1);

  client.stopReading();

  EXPECT_TRUE(client.runUntil([&] { return client.closed(); }));
}

// As on Rocket, a server stop ends open streams instead of waiting for them.
TEST_F(HTTP2StreamServerTest, ServerStopEndsOpenStreams) {
  auto handler = std::make_shared<RangeHandler>();
  serve(handler);
  RawStreamClient client(address());
  client.start("range", 0, 0);
  ASSERT_TRUE(client.runUntil([&] { return client.frames().size() > 1; }));

  std::thread stopper([&] { stopServer(); });
  const bool ended = client.runUntil([&] { return client.ended(); });
  stopper.join();

  ASSERT_TRUE(ended);
  EXPECT_EQ(client.frames().back(), "rpc error SERVER_CLOSING_CONNECTION");
  EXPECT_TRUE(handler->stopped.ready());
}

// A request that arrives while the server stops gets the shutdown error in its
// own protocol (binary here).
TEST_F(
    HTTP2StreamServerTest, RequestDuringServerStopGetsTheErrorInItsProtocol) {
  serve(std::make_shared<RangeHandler>());
  RawStreamClient client(address());
  // The open request holds up the stop, as an active request.
  client.startWithoutBody();
  client.runFor(100ms);

  std::thread stopper([&] { stopServer(); });
  client.runFor(500ms);
  client.sendBody(request("range", 0, 1));
  client.endRequest();
  const bool ended = client.runUntil([&] { return client.ended(); });
  stopper.join();

  ASSERT_TRUE(ended);
  EXPECT_FALSE(client.isStream());
  EXPECT_EQ(
      readEnvelope(client.body()),
      std::make_pair(std::string("range"), MessageType::T_EXCEPTION));
}

// A client that does not read cannot hold up the server's stop.
TEST_F(HTTP2StreamServerTest, ServerStopResetsClientsThatDoNotRead) {
  serve(std::make_shared<RangeHandler>());
  RawStreamClient client(address(), /* window = */ 1024);
  client.start("range", 0, 0);
  ASSERT_TRUE(client.runUntil([&] { return client.frames().size() > 1; }));
  client.stopReading();

  const auto start = std::chrono::steady_clock::now();
  stopServer();

  EXPECT_LT(std::chrono::steady_clock::now() - start, 4s);
}

} // namespace
} // namespace apache::thrift
