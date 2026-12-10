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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

HANDLER_TAG(ready_static);
HANDLER_TAG(publisher_static);
HANDLER_TAG(subscriber_static);
HANDLER_TAG(reentrant_close_static);
HANDLER_TAG(teardown_probe_static);

class EvbTraceHandler : public TraceHandler {
 public:
  using ExecutionDomainType = EvbExecutionDomain;
  using TraceHandler::TraceHandler;
};

class ReadyHandler {
 public:
  explicit ReadyHandler(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&&) noexcept {
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ++*calls_;
    ctx.cancelAwaitWriteReady();
  }

 private:
  int* calls_;
};

class PublisherHandler {
 public:
  using PublishedEvents = Events<ValueEvent>;

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    PublishedEvents::template fire<ValueEvent>(ctx, msg.template get<int>());
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
};

class SubscriberHandler {
 public:
  using SubscribedEvents = Events<ValueEvent>;

  explicit SubscriberHandler(int* value) : value_(value) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <PipelineEvent E, typename Context>
  void on(Context&, const typename E::Payload& value) noexcept {
    static_assert(std::same_as<E, ValueEvent>);
    *value_ = value;
  }

 private:
  int* value_;
};

class ReentrantCloseHandler {
 public:
  ReentrantCloseHandler(int* inactiveCalls, int* removedCalls)
      : inactiveCalls_(inactiveCalls), removedCalls_(removedCalls) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context& ctx) noexcept {
    ++*removedCalls_;
    ctx.close();
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context& ctx) noexcept {
    ++*inactiveCalls_;
    ctx.close();
  }
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* inactiveCalls_;
  int* removedCalls_;
};

// Records what it sees when it calls the pipeline from onPipelineInactive:
// fireRead's result, whether a write-ready wait armed, and isClosed().
class TeardownProbeHandler {
 public:
  explicit TeardownProbeHandler(
      std::vector<std::tuple<Result, bool, bool>>* seen)
      : seen_(seen) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context& ctx) noexcept {
    const Result read = ctx.pipeline()->fireRead(TypeErasedBox(1));
    ctx.awaitWriteReady();
    seen_->emplace_back(
        read, ctx.isAwaitingWriteReady(), ctx.pipeline()->isClosed());
  }
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context&) noexcept {}

 private:
  std::vector<std::tuple<Result, bool, bool>>* seen_;
};

TEST(StaticPipelineTest, RoutesAndOwnsNonMovableHandlers) {
  folly::EventBase eventBase;
  EvbHeadHandler head;
  EvbTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline =
      StaticPipelineBuilder<EvbHeadHandler, EvbTailHandler, TestAllocator>(
          EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<EvbTraceHandler>(first_static_tag, &trace, "first")
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "second")
          .build();

  static_assert(
      !std::is_polymorphic_v<std::remove_reference_t<decltype(*pipeline)>>);
  EXPECT_EQ(pipeline->handlerCount(), 2);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  pipeline->sendException(first_static_tag, {});
  EXPECT_EQ(tail.exceptionCount(), 1);
  pipeline->sendException(fnv1a_hash("missing"), {});
  EXPECT_EQ(tail.exceptionCount(), 1);
  pipeline->close();

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "first.added",
          "second.added",
          "first.active",
          "second.active",
          "first.read",
          "second.read",
          "second.write",
          "first.write",
          "first.exception",
          "second.exception",
          "second.inactive",
          "first.inactive",
          "second.removed",
          "first.removed"}));
  EXPECT_EQ(tail.readCount(), 1);
  EXPECT_EQ(head.writeCount(), 1);
}

TEST(StaticPipelineTest, DestructionDeactivatesActiveHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  {
    auto pipeline =
        StaticPipelineBuilder<
            StaticHeadHandler,
            StaticTailHandler,
            TestAllocator>(EvbExecutionDomain(eventBase))
            .setHead(&head)
            .setTail(&tail)
            .setAllocator(&allocator)
            .addNextDuplex<TraceHandler>(first_static_tag, &trace, "handler")
            .build();
    pipeline->activate();
  }

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "handler.added",
          "handler.active",
          "handler.inactive",
          "handler.removed"}));
}

TEST(StaticPipelineTest, ReentrantCloseRemovesHandlersOnce) {
  enum class Teardown { Close, DestroyActive, DeferActive, DeferInactive };
  for (const auto teardown :
       {Teardown::Close,
        Teardown::DestroyActive,
        Teardown::DeferActive,
        Teardown::DeferInactive}) {
    SCOPED_TRACE(static_cast<int>(teardown));
    folly::EventBase eventBase;
    StaticHeadHandler head;
    StaticTailHandler tail;
    TestAllocator allocator;
    int inactiveCalls = 0;
    int removedCalls = 0;

    auto pipeline =
        StaticPipelineBuilder<
            StaticHeadHandler,
            StaticTailHandler,
            TestAllocator>(EvbExecutionDomain(eventBase))
            .setHead(&head)
            .setTail(&tail)
            .setAllocator(&allocator)
            .addNextInbound<ReentrantCloseHandler>(
                reentrant_close_static_tag, &inactiveCalls, &removedCalls)
            .build();

    const bool active = teardown != Teardown::DeferInactive;
    if (active) {
      pipeline->activate();
    }
    if (teardown == Teardown::Close) {
      pipeline->close();
    } else if (teardown == Teardown::DestroyActive) {
      pipeline.reset();
    } else {
      using Pipeline = std::remove_reference_t<decltype(*pipeline)>;
      Pipeline::Guard guard(pipeline.get());
      pipeline.reset();
      EXPECT_EQ(inactiveCalls, 0);
      EXPECT_EQ(removedCalls, 0);
    }

    EXPECT_EQ(inactiveCalls, active ? 1 : 0);
    EXPECT_EQ(removedCalls, 1);
  }
}

TEST(StaticPipelineTest, FiresAndWaitsDuringTeardownPassAreRefused) {
  enum class Teardown { Close, Destroy, DeferDestroy };
  for (const auto teardown :
       {Teardown::Close, Teardown::Destroy, Teardown::DeferDestroy}) {
    SCOPED_TRACE(static_cast<int>(teardown));
    folly::EventBase eventBase;
    StaticHeadHandler head;
    StaticTailHandler tail;
    TestAllocator allocator;
    std::vector<std::tuple<Result, bool, bool>> seen;

    auto pipeline = StaticPipelineBuilder<
                        StaticHeadHandler,
                        StaticTailHandler,
                        TestAllocator>(EvbExecutionDomain(eventBase))
                        .setHead(&head)
                        .setTail(&tail)
                        .setAllocator(&allocator)
                        .addNextDuplex<TeardownProbeHandler>(
                            teardown_probe_static_tag, &seen)
                        .build();
    pipeline->activate();

    if (teardown == Teardown::Close) {
      pipeline->close();
    } else if (teardown == Teardown::Destroy) {
      pipeline.reset();
    } else {
      using Pipeline = std::remove_reference_t<decltype(*pipeline)>;
      Pipeline::Guard guard(pipeline.get());
      pipeline.reset();
    }

    // fireRead's result, whether the wait armed, and isClosed().
    EXPECT_THAT(seen, ElementsAre(std::tuple(Result::Error, false, true)));
  }
}

TEST(StaticPipelineTest, StaticHandlersDispatchReadyAndEvents) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int readyCalls = 0;
  int eventValue = 0;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<ReadyHandler>(
          ready_static_tag.id, &readyCalls));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<SubscriberHandler>(
          subscriber_static_tag.id, &eventValue));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<PublisherHandler>(publisher_static_tag)
                      .addStaticHandlers(std::move(erasedHandlers))
                      .build();

  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  EXPECT_TRUE(pipeline->hasPendingWriteReady());
  pipeline->onWriteReady();
  EXPECT_EQ(readyCalls, 1);
  EXPECT_FALSE(pipeline->hasPendingWriteReady());

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(eventValue, 17);

  auto publisher = pipeline->bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  EXPECT_EQ(eventValue, 23);
}

TEST(StaticPipelineTest, ExposesTypedState) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto builder = StaticPipelineBuilder<
                     StaticHeadHandler,
                     StaticTailHandler,
                     TestAllocator>(EvbExecutionDomain(eventBase))
                     .setHead(&head)
                     .setTail(&tail)
                     .setAllocator(&allocator)
                     .addState<PipelineState>();
  auto pipeline =
      std::move(builder)
          .template addNextDuplexTemplate<StatefulHandler>(state_static_tag)
          .build();

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{2}), Result::Success);
  EXPECT_EQ(tail.readCount(), 2);
  EXPECT_EQ(pipeline->state<PipelineState>().reads, 2);
}

TEST(StaticPipelineTest, DispatchesReadyAndTypedEvents) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int readyCalls = 0;
  int eventValue = 0;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<ReadyHandler>(ready_static_tag, &readyCalls)
          .addNextInbound<PublisherHandler>(publisher_static_tag)
          .addNextInbound<SubscriberHandler>(subscriber_static_tag, &eventValue)
          .build();

  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  EXPECT_TRUE(pipeline->hasPendingWriteReady());
  pipeline->onWriteReady();
  EXPECT_EQ(readyCalls, 1);
  EXPECT_FALSE(pipeline->hasPendingWriteReady());

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{17}), Result::Success);
  EXPECT_EQ(eventValue, 17);

  auto publisher = pipeline->bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  EXPECT_EQ(eventValue, 23);
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
