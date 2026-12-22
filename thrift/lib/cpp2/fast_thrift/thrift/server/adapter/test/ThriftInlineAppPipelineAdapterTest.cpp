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

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <thread>

#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineSpec.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticContextHandle.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftInlineAppPipelineAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/ApplicationPipelineRequest.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Event.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/common/Messages.h>

namespace apache::thrift::fast_thrift::thrift {
namespace {

using namespace testing;

namespace cp = channel_pipeline;
HANDLER_TAG(application);
HANDLER_TAG(forwarding);

struct Observation {
  int requests{0};
  uint32_t streamId{0};
  int active{0};
  int inactive{0};
  int removed{0};
  int exceptions{0};
  cp::Result readResult{cp::Result::Success};
  bool retainReply{false};
  std::optional<cp::StaticContextHandle> pendingReply;
};

class Application {
 public:
  explicit Application(Observation* observation) : observation_(observation) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {
    ++observation_->removed;
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {
    ++observation_->active;
  }
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {
    ++observation_->inactive;
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onException(Context&, folly::exception_wrapper&&) noexcept {
    ++observation_->exceptions;
  }

  template <typename Context>
  cp::Result onRead(Context&, cp::TypeErasedBox&& box) noexcept {
    auto incoming = box.take<ApplicationPipelineRequestMessage>();
    ++observation_->requests;
    observation_->streamId = incoming.request.streamId;
    if (observation_->retainReply) {
      observation_->pendingReply.emplace(std::move(incoming.reply));
    }
    return observation_->readResult;
  }

 private:
  Observation* observation_;
};

class Forwarding {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& error) noexcept {
    ctx.fireException(std::move(error));
  }
  template <typename Context>
  cp::Result onRead(Context& ctx, cp::TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
};

class Head {
 public:
  using SubscribedEvents = cp::Events<ThriftServerCloseConnectionEvent>;

  template <cp::PipelineEvent E>
    requires std::same_as<E, ThriftServerCloseConnectionEvent>
  void on(const ThriftServerCloseConnectionEvent& event) noexcept {
    EXPECT_FALSE(event.forceClose);
    ++closeRequests;
  }

  template <typename Context>
  cp::Result onWrite(Context&, cp::TypeErasedBox&& box) noexcept {
    auto response = box.take<int>();
    writes += response;
    return writeResult;
  }
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept { ++inactive; }
  void onReadReady() noexcept {}
  int inactive{0};
  int closeRequests{0};
  int writes{0};
  cp::Result writeResult{cp::Result::Success};
};

class ThriftInlineAppPipelineAdapterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto application = buildApplication(eventBase_, observation_);
    application_ = application.ref();
    pipeline_ = buildPipeline(std::move(application));
    pipeline_->activate();
  }

  static cp::PipelineOwner buildApplication(
      folly::EventBase& eventBase, Observation& observation) {
    return cp::PipelineSpec()
        .add<Application>(application_tag, &observation)
        .build(cp::EvbExecutionDomain{eventBase});
  }

  cp::PipelineOwner buildPipeline(cp::PipelineOwner application) {
    adapter_ = std::make_unique<ThriftInlineAppPipelineAdapter>(
        std::move(application));
    auto pipeline =
        cp::StaticPipelineBuilder<Head, ThriftInlineAppPipelineAdapter>(
            cp::EvbExecutionDomain{eventBase_})
            .setHead(&head_)
            .setTail(adapter_.get())
            .setAllocator(&allocator_)
            .addNextInbound<Forwarding>(forwarding_tag)
            .build();
    return cp::PipelineOwner(std::move(pipeline));
  }

  static cp::TypeErasedBox makeRequest(uint32_t streamId = 1) {
    ThriftServerRequestMessage request;
    request.streamId = streamId;
    request.payload = ThriftServerRequestResponsePayload{};
    return cp::erase_and_box(std::move(request));
  }

  cp::Result readRequest(uint32_t streamId = 1) {
    auto result = cp::Result::Error;
    eventBase_.runInLoop(
        [&] { result = pipeline_->fireRead(makeRequest(streamId)); });
    eventBase_.loopOnce();
    return result;
  }

  folly::EventBase eventBase_;
  Observation observation_;
  Head head_;
  cp::SimpleBufferAllocator allocator_;
  cp::PipelineRef application_;
  std::unique_ptr<ThriftInlineAppPipelineAdapter> adapter_;
  cp::PipelineOwner pipeline_;
};

TEST_F(ThriftInlineAppPipelineAdapterTest, ForwardsRequestsToApplication) {
  EXPECT_EQ(readRequest(7), cp::Result::Success);
  EXPECT_EQ(observation_.requests, 1);
  EXPECT_EQ(observation_.streamId, 7);
  EXPECT_EQ(observation_.active, 1);
}

TEST(ThriftInlineAppPipelineAdapterExecutionTest, ForwardsOnInlineExecution) {
  cp::InlineExecution domain;
  Observation observation;
  Head head;
  cp::SimpleBufferAllocator allocator;
  auto application = cp::PipelineSpec()
                         .add<Application>(application_tag, &observation)
                         .build(domain);
  ThriftInlineAppPipelineAdapter adapter(std::move(application));
  auto pipeline =
      cp::StaticPipelineBuilder<Head, ThriftInlineAppPipelineAdapter>::
          forExecutionDomain(domain)
              .setHead(&head)
              .setTail(&adapter)
              .setAllocator(&allocator)
              .build();
  domain.post([&] {
    pipeline->activate();
    ThriftServerRequestMessage request;
    request.streamId = 9;
    request.payload = ThriftServerRequestResponsePayload{};
    EXPECT_EQ(
        pipeline->fireRead(cp::erase_and_box(std::move(request))),
        cp::Result::Success);
    pipeline->deactivate();
  });
  EXPECT_EQ(observation.requests, 1);
  EXPECT_EQ(observation.streamId, 9);
}

#ifndef NDEBUG
using ThriftInlineAppPipelineAdapterDeathTest =
    ThriftInlineAppPipelineAdapterTest;

TEST_F(ThriftInlineAppPipelineAdapterDeathTest, RejectsReadOutsideEventBase) {
  EXPECT_DEATH_IF_SUPPORTED(
      (void)pipeline_->fireRead(makeRequest()),
      "Forward the request in the Thrift pipeline's execution domain");
}
#endif

TEST_F(ThriftInlineAppPipelineAdapterTest, CloseRequestsDrainAndNotifiesOwner) {
  int closeCalls = 0;
  adapter_->setOnClosed([&] { ++closeCalls; });
  adapter_->close();
  EXPECT_EQ(head_.closeRequests, 1);
  EXPECT_EQ(closeCalls, 0);

  pipeline_->bindEvents<cp::Events<ThriftServerConnectionClosedEvent>>()
      .fire<ThriftServerConnectionClosedEvent>();
  EXPECT_EQ(closeCalls, 1);
}

TEST_F(
    ThriftInlineAppPipelineAdapterTest,
    ConnectionExceptionsDeactivateTransport) {
  pipeline_->fireException(
      folly::make_exception_wrapper<std::runtime_error>("connection failed"));
  EXPECT_EQ(observation_.exceptions, 1);
  EXPECT_EQ(observation_.inactive, 1);
  EXPECT_EQ(head_.inactive, 1);
}

TEST_F(
    ThriftInlineAppPipelineAdapterTest, DestructionClosesGuardedApplication) {
  auto guard = application_.guard();
  pipeline_.reset();

  EXPECT_EQ(observation_.inactive, 1);
  EXPECT_THAT(observation_.removed, Eq(1));

  // The delete that the guard delayed runs no hook again.
  guard.reset();
  EXPECT_THAT(observation_.removed, Eq(1));
}

TEST_F(ThriftInlineAppPipelineAdapterTest, InlineReplyReturnsDownstreamResult) {
  observation_.retainReply = true;
  ASSERT_EQ(readRequest(), cp::Result::Success);
  ASSERT_TRUE(observation_.pendingReply);
  head_.writeResult = cp::Result::Backpressure;
  eventBase_.runInLoop([&] {
    EXPECT_EQ(
        std::move(*observation_.pendingReply).fireWrite(cp::erase_and_box(7)),
        cp::Result::Backpressure);
    EXPECT_EQ(head_.writes, 7);
  });
  eventBase_.loopOnce();
}

TEST_F(ThriftInlineAppPipelineAdapterTest, PostsReplyFromAnotherThread) {
  observation_.retainReply = true;
  ASSERT_EQ(readRequest(), cp::Result::Success);
  ASSERT_TRUE(observation_.pendingReply);
  eventBase_.runInLoop([&] {
    std::thread worker(
        [reply = std::move(*observation_.pendingReply)]() mutable {
          EXPECT_EQ(
              std::move(reply).fireWrite(cp::erase_and_box(7)),
              cp::Result::Success);
        });
    worker.join();
    EXPECT_EQ(head_.writes, 0);
  });
  eventBase_.loopOnce(EVLOOP_NONBLOCK);
  eventBase_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(head_.writes, 7);
}

TEST_F(ThriftInlineAppPipelineAdapterTest, DropsQueuedReplyAfterTeardown) {
  observation_.retainReply = true;
  ASSERT_EQ(readRequest(), cp::Result::Success);
  ASSERT_TRUE(observation_.pendingReply);
  eventBase_.runInLoop([&] {
    std::thread worker(
        [reply = std::move(*observation_.pendingReply)]() mutable {
          EXPECT_EQ(
              std::move(reply).fireWrite(cp::erase_and_box(7)),
              cp::Result::Success);
        });
    worker.join();
    pipeline_.reset();
    EXPECT_EQ(head_.writes, 0);
  });
  eventBase_.loopOnce(EVLOOP_NONBLOCK);
  eventBase_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_EQ(head_.writes, 0);
}

TEST_F(ThriftInlineAppPipelineAdapterTest, ForwardsReplyAfterDeactivation) {
  observation_.retainReply = true;
  ASSERT_EQ(readRequest(), cp::Result::Success);
  ASSERT_TRUE(observation_.pendingReply);
  eventBase_.runInLoop([&] {
    pipeline_->deactivate();
    EXPECT_EQ(
        std::move(*observation_.pendingReply).fireWrite(cp::erase_and_box(7)),
        cp::Result::Success);
  });
  eventBase_.loopOnce();
  EXPECT_EQ(head_.writes, 7);
}

TEST_F(ThriftInlineAppPipelineAdapterTest, RejectsApplicationReadBackpressure) {
  observation_.readResult = cp::Result::Backpressure;
  EXPECT_EQ(readRequest(), cp::Result::Error);
  EXPECT_EQ(observation_.requests, 1);
}

TEST_F(
    ThriftInlineAppPipelineAdapterTest,
    UnhandledApplicationRequestsReturnError) {
  observation_.readResult = cp::Result::Error;
  EXPECT_EQ(readRequest(), cp::Result::Error);
  EXPECT_EQ(observation_.requests, 1);
}

} // namespace
} // namespace apache::thrift::fast_thrift::thrift
