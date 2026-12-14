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

#include <thrift/lib/cpp2/async/ClientBufferedStream.h>

#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

#include <gtest/gtest.h>
#include <folly/CancellationToken.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp/StreamEventHandler.h>
#include <thrift/lib/cpp2/async/ClientInterceptor.h>
#include <thrift/lib/cpp2/async/ClientInterceptorStorage.h>
#include <thrift/lib/cpp2/async/ClientStreamInterceptorContext.h>
#include <thrift/lib/cpp2/async/ServerStream.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

namespace apache::thrift {

using namespace ::testing;

// Serializes i as int and pads by i bytes.
auto encode(folly::Try<int>&& i) -> folly::Try<StreamPayload> {
  if (i.hasValue()) {
    folly::IOBufQueue buf;
    CompactSerializer::serialize(*i, &buf);
    buf.allocate(*i);
    return folly::Try<StreamPayload>({buf.move(), {}});
  } else if (i.hasException()) {
    return folly::Try<StreamPayload>(i.exception());
  } else {
    return folly::Try<StreamPayload>();
  }
}
// Retrieves i and drops the padding.
auto decode(folly::Try<StreamPayload>&& i) -> folly::Try<int> {
  if (i.hasValue()) {
    int out;
    CompactSerializer::deserialize<int>(i.value().payload.get(), out);
    return folly::Try<int>(out);
  } else if (i.hasException()) {
    return folly::Try<int>(i.exception());
  } else {
    return folly::Try<int>();
  }
}

struct ServerCallback : StreamServerCallback {
  bool onStreamRequestN(int32_t credits) override {
    credits_ += credits;
    requested.post();
    return true;
  }
  void onStreamCancel() override { std::terminate(); }
  void resetClientCallback(StreamClientCallback&) override { std::terminate(); }

  folly::coro::Baton requested;
  std::atomic<uint64_t> credits_{0};
};

struct FirstResponseCb : detail::ClientStreamBridge::FirstResponseCallback {
  void onFirstResponse(
      FirstResponsePayload&&,
      detail::ClientStreamBridge::ClientPtr clientStreamBridge) override {
    ptr = std::move(clientStreamBridge);
  }
  void onFirstResponseError(folly::exception_wrapper) override {
    std::terminate();
  }
  detail::ClientStreamBridge::ClientPtr ptr;
};

struct ClientBufferedStreamTest : public Test {
  folly::ScopedEventBaseThread ebt;
  FirstResponseCb firstResponseCb;
  ServerCallback serverCb;
  StreamClientCallback* client;
  void SetUp() override {
    client = detail::ClientStreamBridge::create(&firstResponseCb);
    std::ignore =
        client->onFirstResponse({nullptr, {}}, ebt.getEventBase(), &serverCb);
  }
};

class CancelOnPayloadInterceptor : public ClientInterceptor<int> {
 public:
  explicit CancelOnPayloadInterceptor(bool throwOnCancel)
      : CancelOnPayloadInterceptor(
            true,
            throwOnCancel ? std::make_exception_ptr(folly::OperationCancelled{})
                          : std::exception_ptr{}) {}

  CancelOnPayloadInterceptor(bool cancel, std::exception_ptr error)
      : cancel_(cancel), error_(std::move(error)) {}

  std::string getName() const override { return "CancelOnPayloadInterceptor"; }

  void onStreamPayload(int*, StreamPayloadInfo info) override {
    ASSERT_NE(info.cancellationToken, nullptr);
    EXPECT_FALSE(info.cancellationToken->isCancellationRequested());
    if (cancel_) {
      source.requestCancellation();
    }
    EXPECT_EQ(info.cancellationToken->isCancellationRequested(), cancel_);
    if (error_) {
      std::rethrow_exception(error_);
    }
  }

  void onStreamEnd(int*, const StreamEndInfo& info) noexcept override {
    endInfo = info;
  }

  folly::CancellationSource source;
  std::optional<StreamEndInfo> endInfo;

 private:
  const bool cancel_;
  const std::exception_ptr error_;
};

class ClientBufferedStreamCancellationTest : public ClientBufferedStreamTest {
 private:
  auto makeGenerator(
      const std::shared_ptr<CancelOnPayloadInterceptor>& interceptor,
      int payload,
      size_t memSize) {
    auto interceptors =
        std::make_shared<ClientStreamInterceptorContext::InterceptorList>();
    interceptors->push_back(interceptor);
    auto context = std::make_shared<ClientStreamInterceptorContext>(
        std::move(interceptors),
        std::vector<detail::ClientInterceptorOnRequestStorage>(1));

    ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait([&] {
      std::ignore = client->onStreamNext(*encode(folly::Try(payload)));
      client->onStreamComplete();
    });
    ClientBufferedStream<int> stream(
        std::move(firstResponseCb.ptr),
        decode,
        {.chunkSize = 2, .memSize = memSize});
    stream.setInterceptorContext(std::move(context));
    return std::move(stream).toAsyncGenerator();
  }

 protected:
  void expectPayloadWhenCallbackReturns(size_t memSize) {
    const int payload = 42;
    auto interceptor = std::make_shared<CancelOnPayloadInterceptor>(false);
    auto gen = makeGenerator(interceptor, payload, memSize);

    auto result = folly::coro::blockingWait(
        folly::coro::co_withCancellation(
            interceptor->source.getToken(), gen.next()));
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(*result, payload);
    EXPECT_FALSE(interceptor->endInfo.has_value());

    EXPECT_FALSE(folly::coro::blockingWait(gen.next()).has_value());
    ASSERT_TRUE(interceptor->endInfo.has_value());
    EXPECT_EQ(
        interceptor->endInfo->endReason,
        details::STREAM_ENDING_TYPES::COMPLETE);
    EXPECT_EQ(interceptor->endInfo->totalPayloads, 1);
  }

  void expectStopWhenCallbackThrows(size_t memSize) {
    auto interceptor = std::make_shared<CancelOnPayloadInterceptor>(true);
    auto gen = makeGenerator(interceptor, 42, memSize);

    EXPECT_THROW(
        (void)folly::coro::blockingWait(
            folly::coro::co_withCancellation(
                interceptor->source.getToken(), gen.next())),
        folly::OperationCancelled);
    ASSERT_TRUE(interceptor->endInfo.has_value());
    EXPECT_EQ(
        interceptor->endInfo->endReason, details::STREAM_ENDING_TYPES::CANCEL);
    EXPECT_FALSE(interceptor->endInfo->error);
    EXPECT_EQ(interceptor->endInfo->totalPayloads, 0);
  }

  template <typename Exception>
  void expectErrorWhenCallbackThrows(
      size_t memSize, bool cancel, const Exception& exception) {
    auto interceptor = std::make_shared<CancelOnPayloadInterceptor>(
        cancel, std::make_exception_ptr(exception));
    auto gen = makeGenerator(interceptor, 42, memSize);

    try {
      (void)folly::coro::blockingWait(
          folly::coro::co_withCancellation(
              interceptor->source.getToken(), gen.next()));
      ADD_FAILURE() << "Expected the interceptor exception";
    } catch (const Exception& caught) {
      EXPECT_STREQ(caught.what(), exception.what());
    }

    ASSERT_TRUE(interceptor->endInfo.has_value());
    EXPECT_EQ(
        interceptor->endInfo->endReason, details::STREAM_ENDING_TYPES::ERROR);
    const auto* error =
        interceptor->endInfo->error.template get_exception<Exception>();
    ASSERT_NE(error, nullptr);
    EXPECT_STREQ(error->what(), exception.what());
    EXPECT_EQ(interceptor->endInfo->totalPayloads, 0);
  }

  void expectRuntimeErrorWhenCallbackThrows(size_t memSize, bool cancel) {
    expectErrorWhenCallbackThrows(
        memSize, cancel, std::runtime_error("payload interceptor failed"));
  }
};

TEST_F(
    ClientBufferedStreamCancellationTest,
    CountBufferOperationCancelledWithLiveToken) {
  expectErrorWhenCallbackThrows(0, false, folly::OperationCancelled{});
}

TEST_F(
    ClientBufferedStreamCancellationTest,
    MemoryBufferOperationCancelledWithLiveToken) {
  expectErrorWhenCallbackThrows(64, false, folly::OperationCancelled{});
}

TEST_F(
    ClientBufferedStreamCancellationTest,
    CountBufferRuntimeErrorWithLiveToken) {
  expectRuntimeErrorWhenCallbackThrows(0, false);
}

TEST_F(
    ClientBufferedStreamCancellationTest,
    MemoryBufferRuntimeErrorWithLiveToken) {
  expectRuntimeErrorWhenCallbackThrows(64, false);
}

TEST_F(
    ClientBufferedStreamCancellationTest,
    CountBufferRuntimeErrorWithCancelledToken) {
  expectRuntimeErrorWhenCallbackThrows(0, true);
}

TEST_F(
    ClientBufferedStreamCancellationTest,
    MemoryBufferRuntimeErrorWithCancelledToken) {
  expectRuntimeErrorWhenCallbackThrows(64, true);
}

TEST_F(ClientBufferedStreamCancellationTest, CountBufferYieldsOnReturn) {
  expectPayloadWhenCallbackReturns(0);
}

TEST_F(ClientBufferedStreamCancellationTest, MemoryBufferYieldsOnReturn) {
  expectPayloadWhenCallbackReturns(64);
}

TEST_F(ClientBufferedStreamCancellationTest, CountBufferStopsOnThrow) {
  expectStopWhenCallbackThrows(0);
}

TEST_F(ClientBufferedStreamCancellationTest, MemoryBufferStopsOnThrow) {
  expectStopWhenCallbackThrows(64);
}

TEST_F(ClientBufferedStreamTest, Inline) {
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr), decode, {2, 0});
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait([&] {
    for (int i = 1; i <= 10; ++i) {
      std::ignore = client->onStreamNext(*encode(folly::Try(i)));
    }
    client->onStreamComplete();
  });

  int i = 0;
  std::move(stream).subscribeInline([&](auto val) {
    if (val.hasValue()) {
      EXPECT_EQ(*val, ++i);
    }
  });
  EXPECT_EQ(i, 10);
}

TEST_F(ClientBufferedStreamTest, InlineCancel) {
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr), decode, {2, 0});
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait([&] {
    for (int i = 1; i <= 10; ++i) {
      std::ignore = client->onStreamNext(*encode(folly::Try(i)));
    }
    client->onStreamComplete();
  });

  int i = 0;
  std::move(stream).subscribeInline([&](auto val) {
    if (val.hasValue()) {
      EXPECT_EQ(*val, ++i);
    }
    return i != 6;
  });
  EXPECT_EQ(i, 6);
}

TEST_F(ClientBufferedStreamTest, RefillByCount) {
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr), decode, {10, 0});

  // Refills when half of buffer is used, i.e. after 5th payload
  auto task = co_withExecutor(
                  ebt.getEventBaseKeepAlive(),
                  folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                    auto gen = std::move(stream).toAsyncGenerator();
                    int i = 0;
                    while (auto val = co_await gen.next()) {
                      EXPECT_EQ(*val, ++i);
                      if (i >= 6) {
                        co_await serverCb.requested;
                      } else {
                        EXPECT_FALSE(serverCb.requested.ready());
                      }
                    }
                  }))
                  .start();
  for (int i = 1; i <= 10; ++i) {
    ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
        [&] { std::ignore = client->onStreamNext(*encode(folly::Try(i))); });
  }
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
      [&] { client->onStreamComplete(); });
  std::move(task).get();
}

TEST_F(ClientBufferedStreamTest, RefillByCountCustomThreshold) {
  // bufferReplenishThreshold=3 means replenish after consuming 3 items
  // (when outstanding drops to chunkSize - 3 = 7).
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr),
      decode,
      {.chunkSize = 10, .bufferReplenishThreshold = 3});

  auto task = co_withExecutor(
                  ebt.getEventBaseKeepAlive(),
                  folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                    auto gen = std::move(stream).toAsyncGenerator();
                    int i = 0;
                    while (auto val = co_await gen.next()) {
                      EXPECT_EQ(*val, ++i);
                      if (i >= 4) {
                        co_await serverCb.requested;
                      } else {
                        EXPECT_FALSE(serverCb.requested.ready());
                      }
                    }
                  }))
                  .start();
  for (int i = 1; i <= 10; ++i) {
    ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
        [&] { std::ignore = client->onStreamNext(*encode(folly::Try(i))); });
  }
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
      [&] { client->onStreamComplete(); });
  std::move(task).get();
}

TEST_F(ClientBufferedStreamTest, RefillByCumulativeSize) {
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr), decode, {100, 0});

  // Refills after reading 16kB from wire, i.e. after 4th 4kB payload
  auto task = co_withExecutor(
                  ebt.getEventBaseKeepAlive(),
                  folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                    auto gen = std::move(stream).toAsyncGenerator();
                    int i = 0;
                    while (auto val = co_await gen.next()) {
                      if (++i >= 5) {
                        co_await serverCb.requested;
                      } else {
                        EXPECT_FALSE(serverCb.requested.ready());
                      }
                    }
                  }))
                  .start();
  for (int i = 1; i <= 10; ++i) {
    ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait([&] {
      std::ignore = client->onStreamNext(*encode(folly::Try(1 << 12)));
    });
  }
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
      [&] { client->onStreamComplete(); });
  std::move(task).get();
}

TEST_F(ClientBufferedStreamTest, RefillBySizeTarget) {
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr), decode, {10, 64});

  // Refills when outstanding payload size (9B max * credits) drops below half
  // of 64B target, i.e. after 3 9B payloads left (7/10 consumed)
  auto task = co_withExecutor(
                  ebt.getEventBaseKeepAlive(),
                  folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                    auto gen = std::move(stream).toAsyncGenerator();
                    int i = 0;
                    while (auto val = co_await gen.next()) {
                      if (++i >= 8) {
                        co_await serverCb.requested;
                      } else {
                        EXPECT_FALSE(serverCb.requested.ready());
                      }
                    }
                  }))
                  .start();
  for (int i = 1; i <= 10; ++i) {
    ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
        [&] { std::ignore = client->onStreamNext(*encode(folly::Try(8))); });
  }
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
      [&] { client->onStreamComplete(); });
  std::move(task).get();
}

TEST_F(ClientBufferedStreamTest, MaxChunkSize) {
  // Max credits 3
  ClientBufferedStream<int> stream(
      std::move(firstResponseCb.ptr), decode, {0, 64, 3});

  auto task = co_withExecutor(
                  ebt.getEventBaseKeepAlive(),
                  folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                    auto gen = std::move(stream).toAsyncGenerator();
                    while (auto val = co_await gen.next()) {
                      EXPECT_GE(3, serverCb.credits_);
                    }
                  }))
                  .start();

  auto waitForCredits = [&]() {
    co_withExecutor(
        ebt.getEventBaseKeepAlive(),
        folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
          LOG(INFO) << "Waiting for credits...";
          co_await serverCb.requested;
          serverCb.requested.reset();
          LOG(INFO) << "Got credits " << serverCb.credits_;
        }))
        .start()
        .get();
  };

  for (int i = 1; i <= 10; ++i) {
    waitForCredits();
    ASSERT_LT(0, serverCb.credits_);
    serverCb.credits_--;
    ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
        [&] { std::ignore = client->onStreamNext(*encode(folly::Try(8))); });
  }
  ebt.getEventBaseKeepAlive()->runInEventBaseThreadAndWait(
      [&] { client->onStreamComplete(); });
  std::move(task).get();
}

} // namespace apache::thrift
