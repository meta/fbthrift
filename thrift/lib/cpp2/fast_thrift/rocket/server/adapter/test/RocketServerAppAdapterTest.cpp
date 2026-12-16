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

/**
 * Unit tests for RocketServerAppAdapter.
 *
 * Tests the adapter in isolation: concept satisfaction, delegation to
 * callbacks, and outbound write behavior.
 */

#include <gtest/gtest.h>

#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/server/Event.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/server/Messages.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/server/adapter/RocketServerAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/rocket/server/common/RocketServerAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/transport/WriteCompletion.h>

namespace apache::thrift::fast_thrift::rocket::server::test {

namespace transport = apache::thrift::fast_thrift::transport;

using channel_pipeline::EvbExecutionDomain;
using channel_pipeline::Result;
using channel_pipeline::StaticPipelineBuilder;
using channel_pipeline::TypeErasedBox;
using channel_pipeline::test::StaticMockHeadHandler;
using channel_pipeline::test::StaticMockTailHandler;
using channel_pipeline::test::TestAllocator;

// =============================================================================
// Concept static assertions
// =============================================================================

static_assert(
    RocketServerAppOutboundHandler<RocketServerAppAdapter>,
    "RocketServerAppAdapter must satisfy RocketServerAppOutboundHandler");

static_assert(
    channel_pipeline::TailEndpointHandler<RocketServerAppAdapter>,
    "RocketServerAppAdapter must satisfy TailEndpointHandler");

static_assert(
    RocketServerAppInboundHandler<RocketServerAppAdapter>,
    "RocketServerAppAdapter must satisfy RocketServerAppInboundHandler");

// =============================================================================
// Unit tests
// =============================================================================

TEST(RocketServerAppAdapterTest, OnReadDelegatesToCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int requestCount = 0;

  adapter->setRequestHandlers(
      &requestCount,
      +[](void* ctx, TypeErasedBox&& /*msg*/) noexcept -> Result {
        (*static_cast<int*>(ctx))++;
        return Result::Success;
      },
      [](folly::exception_wrapper&&) noexcept {});

  auto box = channel_pipeline::erase_and_box(
      rocket::server::RocketRequestMessage{.frame = {}, .streamId = 1});

  auto result = adapter->onRead(
      channel_pipeline::test::inertEndpointContext(), std::move(box));
  EXPECT_EQ(result, Result::Success);
  EXPECT_EQ(requestCount, 1);
}

TEST(RocketServerAppAdapterTest, OnExceptionDelegatesToCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int errorCount = 0;

  adapter->setRequestHandlers(
      nullptr,
      +[](void*, TypeErasedBox&&) noexcept -> Result {
        return Result::Success;
      },
      [&](folly::exception_wrapper&& /*e*/) noexcept { errorCount++; });

  adapter->onException(
      folly::make_exception_wrapper<std::runtime_error>("test error"));

  EXPECT_EQ(errorCount, 1);
}

TEST(RocketServerAppAdapterTest, OnReadWithoutCallbackReturnsError) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  // No callback set

  auto box =
      channel_pipeline::erase_and_box(rocket::server::RocketRequestMessage{});
  auto result = adapter->onRead(
      channel_pipeline::test::inertEndpointContext(), std::move(box));
  EXPECT_EQ(result, Result::Error);
}

TEST(RocketServerAppAdapterTest, OnPipelineActiveFiresOnConnectCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int connectCount = 0;

  adapter->setLifecycleHandlers(
      [&]() noexcept { connectCount++; }, []() noexcept {});

  adapter->onPipelineActive();
  EXPECT_EQ(connectCount, 1);
}

TEST(RocketServerAppAdapterTest, OnPipelineInactiveFiresOnDisconnectCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int disconnectCount = 0;

  adapter->setLifecycleHandlers(
      []() noexcept {}, [&]() noexcept { disconnectCount++; });

  adapter->onPipelineActive();
  adapter->onPipelineInactive();
  EXPECT_EQ(disconnectCount, 1);
}

TEST(
    RocketServerAppAdapterTest,
    HandlerRemovedAfterDeactivateDoesNotRefireDisconnect) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int disconnectCount = 0;

  adapter->setLifecycleHandlers(
      []() noexcept {}, [&]() noexcept { disconnectCount++; });

  adapter->onPipelineActive();
  adapter->onPipelineInactive();
  EXPECT_EQ(disconnectCount, 1);

  adapter->handlerRemoved();
  // handlerRemoved must not synthesize a second disconnect.
  EXPECT_EQ(disconnectCount, 1);
}

TEST(RocketServerAppAdapterTest, LifecycleCallbacksNoOpWhenUnset) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  // No setLifecycleHandlers call.
  adapter->onPipelineActive();
  adapter->onPipelineInactive();
  adapter->handlerRemoved();
  // Reaching here without crash is the test.
}

TEST(RocketServerAppAdapterTest, LifecycleAndErrorChannelsAreIndependent) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int errorCount = 0;
  int inactiveCount = 0;

  adapter->setRequestHandlers(
      nullptr,
      +[](void*, TypeErasedBox&&) noexcept -> Result {
        return Result::Success;
      },
      [&](folly::exception_wrapper&&) noexcept { errorCount++; });
  adapter->setLifecycleHandlers(
      []() noexcept {}, [&]() noexcept { inactiveCount++; });

  // Lifecycle event must NOT route through the error callback.
  adapter->onPipelineActive();
  adapter->onPipelineInactive();
  EXPECT_EQ(inactiveCount, 1);
  EXPECT_EQ(errorCount, 0);

  // Error event must NOT route through the lifecycle callback.
  adapter->onException(
      folly::make_exception_wrapper<std::runtime_error>("boom"));
  EXPECT_EQ(errorCount, 1);
  EXPECT_EQ(inactiveCount, 1);
}

TEST(RocketServerAppAdapterTest, OnWriteReadyInvokesCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int readyCount = 0;
  adapter->setOnWriteReady([&]() noexcept { readyCount++; });

  adapter->onWriteReady();
  adapter->onWriteReady();

  EXPECT_EQ(readyCount, 2);
}

TEST(RocketServerAppAdapterTest, OnWriteReadyNoOpWhenCallbackUnset) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  // No setOnWriteReady call — must not crash.
  adapter->onWriteReady();
}

TEST(RocketServerAppAdapterTest, OnEventInvokesOnWriteCompleteCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  struct State {
    int count{0};
    transport::WriteCompletionStatus status{};
    uint32_t streamId{0};
  } state;
  adapter->setOnWriteComplete(
      &state, +[](void* ctx, const RocketWriteCompleteEvent& e) noexcept {
        auto* s = static_cast<State*>(ctx);
        s->count++;
        s->status = e.status;
        s->streamId = e.streamId;
      });

  adapter->on<RocketWriteCompleteEvent>(RocketWriteCompleteEvent{
      .streamId = 3,
      .status = transport::WriteCompletionStatus::Error,
      .quiesced = false,
  });

  EXPECT_EQ(state.count, 1);
  EXPECT_EQ(state.status, transport::WriteCompletionStatus::Error);
  EXPECT_EQ(state.streamId, 3u);
}

TEST(RocketServerAppAdapterTest, OnEventNoOpWhenCallbackUnset) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  // No setOnWriteComplete call — must not crash.
  adapter->on<RocketWriteCompleteEvent>(RocketWriteCompleteEvent{
      .streamId = 1,
      .status = transport::WriteCompletionStatus::Success,
      .quiesced = false,
  });
}

TEST(RocketServerAppAdapterTest, HandlerRemovedClearsOnWriteCompleteCallback) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int count = 0;
  adapter->setOnWriteComplete(
      &count, +[](void* ctx, const RocketWriteCompleteEvent&) noexcept {
        (*static_cast<int*>(ctx))++;
      });

  adapter->handlerRemoved();
  adapter->on<RocketWriteCompleteEvent>(RocketWriteCompleteEvent{
      .streamId = 1,
      .status = transport::WriteCompletionStatus::Success,
      .quiesced = false,
  });

  EXPECT_EQ(count, 0);
}

HANDLER_TAG(mock_head_tag);

TEST(RocketServerAppAdapterTest, WriteWithPipelineCallsFireWrite) {
  folly::EventBase evb;
  StaticMockHeadHandler head;
  head.setOnWriteCallback(
      [](channel_pipeline::TypeErasedBox&&) { return Result::Success; });
  TestAllocator allocator;
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());

  // Server pipeline: head=transport(mock), tail=app(adapter)
  auto pipeline = StaticPipelineBuilder<
                      StaticMockHeadHandler,
                      RocketServerAppAdapter,
                      TestAllocator>(EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(adapter.get())
                      .setAllocator(&allocator)
                      .build();

  adapter->setPipeline(pipeline.get());

  RocketResponseMessage msg{
      .frame =
          apache::thrift::fast_thrift::frame::ComposedFrame{
              .frameType =
                  apache::thrift::fast_thrift::frame::FrameType::PAYLOAD,
              .streamId = 1,
              .metadata = nullptr,
              .data = folly::IOBuf::copyBuffer("response"),
          },
  };

  auto result = adapter->write(std::move(msg));
  EXPECT_EQ(result, Result::Success);
  // Write goes from tail→head, so mock head should receive it
  EXPECT_EQ(head.writeCount(), 1);

  pipeline->deactivate();
  pipeline->close();
  adapter->resetPipeline();
}

TEST(RocketServerAppAdapterTest, NotifyReadReadyFiresPipelineOnReadReady) {
  folly::EventBase evb;
  StaticMockHeadHandler head;
  TestAllocator allocator;
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());

  auto pipeline = StaticPipelineBuilder<
                      StaticMockHeadHandler,
                      RocketServerAppAdapter,
                      TestAllocator>(EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(adapter.get())
                      .setAllocator(&allocator)
                      .build();
  adapter->setPipeline(pipeline.get());

  adapter->notifyReadReady();

  EXPECT_EQ(head.onReadReadyCount(), 1);

  pipeline->close();
  adapter->resetPipeline();
}

TEST(RocketServerAppAdapterTest, NotifyReadReadyNoOpWhenPipelineUnset) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  // No setPipeline call — must not crash.
  adapter->notifyReadReady();
}

TEST(RocketServerAppAdapterTest, RocketWriteCompleteDeliveredThroughPipeline) {
  folly::EventBase evb;
  StaticMockHeadHandler head;
  TestAllocator allocator;
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());

  struct WriteState {
    int count{0};
    uint32_t streamId{0};
  } writeState;
  adapter->setOnWriteComplete(
      &writeState, +[](void* ctx, const RocketWriteCompleteEvent& e) noexcept {
        auto* s = static_cast<WriteState*>(ctx);
        s->count++;
        s->streamId = e.streamId;
      });
  auto pipeline = StaticPipelineBuilder<
                      StaticMockHeadHandler,
                      RocketServerAppAdapter,
                      TestAllocator>(EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(adapter.get())
                      .setAllocator(&allocator)
                      .build();

  // The enriched event reaches the subscribed callback.
  pipeline->fireEvent<RocketWriteCompleteEvent>(RocketWriteCompleteEvent{
      .streamId = 4,
      .status = transport::WriteCompletionStatus::Success,
      .quiesced = false,
  });
  EXPECT_EQ(writeState.count, 1);
  EXPECT_EQ(writeState.streamId, 4u);

  // The raw transport event is not delivered — the adapter subscribes only to
  // RocketWriteComplete.
  pipeline->fireEvent<TransportWriteCompleteEvent>(TransportWriteCompleteEvent{
      .status = transport::WriteCompletionStatus::Success,
      .bytes = 256,
  });
  EXPECT_EQ(writeState.count, 1);

  pipeline->close();
}

TEST(RocketServerAppAdapterTest, OnReadDirectHandlerDispatchesAndClears) {
  RocketServerAppAdapter::Ptr adapter(new RocketServerAppAdapter());
  int requestCount = 0;

  adapter->setRequestHandlers(
      &requestCount,
      +[](void* ctx, TypeErasedBox&& /*msg*/) noexcept -> Result {
        ++(*static_cast<int*>(ctx));
        return Result::Success;
      },
      [](folly::exception_wrapper&&) noexcept {});

  auto box = channel_pipeline::erase_and_box(
      rocket::server::RocketRequestMessage{.frame = {}, .streamId = 7});
  EXPECT_EQ(
      adapter->onRead(
          channel_pipeline::test::inertEndpointContext(), std::move(box)),
      Result::Success);
  EXPECT_EQ(requestCount, 1);

  adapter->onPipelineActive();
  adapter->onPipelineInactive();
  adapter->handlerRemoved();

  auto afterClose = channel_pipeline::erase_and_box(
      rocket::server::RocketRequestMessage{.frame = {}, .streamId = 9});
  EXPECT_EQ(
      adapter->onRead(
          channel_pipeline::test::inertEndpointContext(),
          std::move(afterClose)),
      Result::Error);
  EXPECT_EQ(requestCount, 1);
}

} // namespace apache::thrift::fast_thrift::rocket::server::test
