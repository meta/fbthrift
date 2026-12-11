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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineRef.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <cstddef>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

static_assert(!std::is_default_constructible_v<detail::ErasedStaticHandler>);

class DestructionCountingHandler {
 public:
  explicit DestructionCountingHandler(int* destructions)
      : destructions_(destructions) {}
  ~DestructionCountingHandler() { ++*destructions_; }
  DestructionCountingHandler(const DestructionCountingHandler&) = delete;
  DestructionCountingHandler& operator=(const DestructionCountingHandler&) =
      delete;
  DestructionCountingHandler(DestructionCountingHandler&&) = delete;
  DestructionCountingHandler& operator=(DestructionCountingHandler&&) = delete;

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}

 private:
  int* destructions_;
};

class IndexRecordingHandler {
 public:
  explicit IndexRecordingHandler(std::size_t* index) : index_(index) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    *index_ = ctx.handlerIndex();
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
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
  std::size_t* index_;
};

class IndexRecordingTail {
 public:
  explicit IndexRecordingTail(std::size_t* index) : index_(index) {}

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&&) noexcept {
    *index_ = ctx.handlerIndex();
    return Result::Success;
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

 private:
  std::size_t* index_;
};

class DeactivateOnReadHandler {
 public:
  explicit DeactivateOnReadHandler(std::vector<std::string>* trace)
      : trace_(trace) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {
    trace_->emplace_back("typed.inactive");
  }
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&&) noexcept {
    trace_->emplace_back("typed.read");
    ctx.deactivate();
    return Result::Success;
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}

 private:
  std::vector<std::string>* trace_;
};

class OrderedSubscriber {
 public:
  using SubscribedEvents = Events<ValueEvent>;

  OrderedSubscriber(std::vector<int>* order, int id) : order_(order), id_(id) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <PipelineEvent E, typename Context>
  void on(Context&, const typename E::Payload&) noexcept {
    order_->push_back(id_);
  }

 private:
  std::vector<int>* order_;
  int id_;
};

class OrderedPublisher : public OrderedSubscriber {
 public:
  using OrderedSubscriber::OrderedSubscriber;
  using PublishedEvents = Events<ValueEvent>;

  template <typename Context>
  Result onRead(Context& ctx, TypeErasedBox&& msg) noexcept {
    PublishedEvents::fire<ValueEvent>(ctx, 23);
    return ctx.fireRead(std::move(msg));
  }
};

TEST(StaticPipelineTest, ErasedHandlersDestroyOwnersExactlyOnce) {
  int destructions = 0;
  {
    std::vector<detail::ErasedStaticHandler> handlers;
    handlers.reserve(1);
    handlers.push_back(
        detail::makeErasedStaticHandler<DestructionCountingHandler>(
            first_erased_static_tag.id, &destructions));
    handlers.push_back(
        detail::makeErasedStaticHandler<DestructionCountingHandler>(
            second_erased_static_tag.id, &destructions));
    EXPECT_EQ(destructions, 0);

    auto replacement =
        detail::makeErasedStaticHandler<DestructionCountingHandler>(
            first_static_tag.id, &destructions);
    handlers.front() = std::move(replacement);
    EXPECT_EQ(destructions, 1);
  }
  EXPECT_EQ(destructions, 3);
}

TEST(StaticPipelineTest, SplicesErasedHandlersInOrder) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased-first"));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, &trace, "erased-second"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextDuplex<TraceHandler>(
              second_static_tag, &trace, "typed-second")
          .build();

  EXPECT_EQ(pipeline->handlerCount(), 4);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  pipeline->close();

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "typed-first.added",     "erased-first.added",
          "erased-second.added",   "typed-second.added",
          "typed-first.active",    "erased-first.active",
          "erased-second.active",  "typed-second.active",
          "typed-first.read",      "erased-first.read",
          "erased-second.read",    "typed-second.read",
          "typed-second.write",    "erased-second.write",
          "erased-first.write",    "typed-first.write",
          "typed-second.inactive", "erased-second.inactive",
          "erased-first.inactive", "typed-first.inactive",
          "typed-second.removed",  "erased-second.removed",
          "erased-first.removed",  "typed-first.removed"}));
}

TEST(StaticPipelineTest, SplicesTypedSegmentAsLogicalHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              first_erased_static_tag.id, &trace, "segment-first")
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              second_erased_static_tag.id, &trace, "segment-second")
          .build());

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticSegments(std::move(segments))
          .addNextDuplex<TraceHandler>(
              second_static_tag, &trace, "typed-second")
          .build();

  static_assert(sizeof(detail::StaticSegmentContext<void, 0>) == sizeof(void*));
  EXPECT_EQ(pipeline->handlerCount(), 4);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(
      pipeline->sendRead(second_erased_static_tag, TypeErasedBox{1}),
      Result::Success);
  pipeline->close();

  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "typed-first.added",      "segment-first.added",
          "segment-second.added",   "typed-second.added",
          "typed-first.active",     "segment-first.active",
          "segment-second.active",  "typed-second.active",
          "typed-first.read",       "segment-first.read",
          "segment-second.read",    "typed-second.read",
          "typed-second.write",     "segment-second.write",
          "segment-first.write",    "typed-first.write",
          "segment-second.read",    "typed-second.read",
          "typed-second.inactive",  "segment-second.inactive",
          "segment-first.inactive", "typed-first.inactive",
          "typed-second.removed",   "segment-second.removed",
          "segment-first.removed",  "typed-first.removed"}));
}

TEST(StaticPipelineTest, SplicesErasedHandlerAsSingletonSegment) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentTraceHandler>(
              first_erased_static_tag.id, &trace, "typed-segment")
          .build());
  segments.push_back(makeErasedStaticHandlerSegment(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, &trace, "erased-handler")));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "before")
          .addStaticSegments(std::move(segments))
          .addNextDuplex<TraceHandler>(second_static_tag, &trace, "after")
          .build();

  EXPECT_EQ(pipeline->handlerCount(), 4);
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  pipeline->fireException(
      folly::make_exception_wrapper<std::runtime_error>("test exception"));
  pipeline->close();

  EXPECT_EQ(tail.exceptionCount(), 1);
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "before.added",
          "typed-segment.added",
          "erased-handler.added",
          "after.added",
          "before.active",
          "typed-segment.active",
          "erased-handler.active",
          "after.active",
          "before.read",
          "typed-segment.read",
          "erased-handler.read",
          "after.read",
          "after.write",
          "erased-handler.write",
          "typed-segment.write",
          "before.write",
          "before.exception",
          "typed-segment.exception",
          "erased-handler.exception",
          "after.exception",
          "after.inactive",
          "erased-handler.inactive",
          "typed-segment.inactive",
          "before.inactive",
          "after.removed",
          "erased-handler.removed",
          "typed-segment.removed",
          "before.removed"}));
}

TEST(StaticPipelineTest, TargetsHandlersWithoutCrossingSplice) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased-first"));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, &trace, "erased-second"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextDuplex<TraceHandler>(
              second_static_tag, &trace, "typed-second")
          .build();

  trace.clear();
  EXPECT_EQ(
      pipeline->sendRead(second_static_tag, TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(trace, (std::vector<std::string>{"typed-second.read"}));

  trace.clear();
  EXPECT_EQ(
      pipeline->sendWrite(
          first_static_tag, erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(trace, (std::vector<std::string>{"typed-first.write"}));

  trace.clear();
  pipeline->sendException(second_static_tag, {});
  EXPECT_EQ(trace, (std::vector<std::string>{"typed-second.exception"}));

  trace.clear();
  EXPECT_EQ(
      pipeline->sendRead(first_erased_static_tag, TypeErasedBox{1}),
      Result::Success);
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "erased-first.read", "erased-second.read", "typed-second.read"}));

  trace.clear();
  EXPECT_EQ(
      pipeline->sendWrite(
          second_erased_static_tag, erase_and_box(folly::IOBuf::create(0))),
      Result::Success);
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "erased-second.write", "erased-first.write", "typed-first.write"}));

  trace.clear();
  pipeline->sendException(first_erased_static_tag, {});
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "erased-first.exception",
          "erased-second.exception",
          "typed-second.exception"}));
}

TEST(StaticPipelineTest, ReportsLogicalHandlerIndicesAcrossSplice) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  std::size_t tailIndex = 0;
  IndexRecordingTail tail(&tailIndex);
  TestAllocator allocator;
  std::size_t firstIndex = 0;
  std::size_t erasedIndex = 0;
  std::size_t secondIndex = 0;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<IndexRecordingHandler>(
          first_erased_static_tag.id, &erasedIndex));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          IndexRecordingTail,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<IndexRecordingHandler>(first_static_tag, &firstIndex)
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextDuplex<IndexRecordingHandler>(second_static_tag, &secondIndex)
          .build();

  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(firstIndex, 0);
  EXPECT_EQ(erasedIndex, 1);
  EXPECT_EQ(secondIndex, 2);
  EXPECT_EQ(tailIndex, 3);
}

TEST(StaticPipelineTest, TypedDeactivateDoesNotCrossSplice) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<DeactivateOnReadHandler>(first_static_tag, &trace)
          .addStaticHandlers(std::move(erasedHandlers))
          .build();

  pipeline->activate();
  trace.clear();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{1}), Result::Success);
  EXPECT_EQ(trace, (std::vector<std::string>{"typed.read", "typed.inactive"}));
}

std::vector<detail::ErasedStaticHandler> makeTwoErasedTraceHandlers(
    std::vector<std::string>* trace) {
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, trace, "erased-first"));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          second_erased_static_tag.id, trace, "erased-second"));
  return erasedHandlers;
}

TEST(StaticPipelineTest, SplicesErasedRunBeforeEveryTypedHandler) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addStaticHandlers(makeTwoErasedTraceHandlers(&trace))
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed")
          .build();
  pipeline->activate();
  pipeline->close();

  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "erased-first.added",
          "erased-second.added",
          "typed.added",
          "erased-first.active",
          "erased-second.active",
          "typed.active",
          "typed.inactive",
          "erased-second.inactive",
          "erased-first.inactive",
          "typed.removed",
          "erased-second.removed",
          "erased-first.removed"}));
}

TEST(StaticPipelineTest, SplicesErasedRunAfterEveryTypedHandler) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed")
          .addStaticHandlers(makeTwoErasedTraceHandlers(&trace))
          .build();
  pipeline->activate();
  pipeline->close();

  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "typed.added",
          "erased-first.added",
          "erased-second.added",
          "typed.active",
          "erased-first.active",
          "erased-second.active",
          "erased-second.inactive",
          "erased-first.inactive",
          "typed.inactive",
          "erased-second.removed",
          "erased-first.removed",
          "typed.removed"}));
}

TEST(StaticPipelineTest, RunsLifecycleOfPipelineWithOnlyErasedHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addStaticHandlers(makeTwoErasedTraceHandlers(&trace))
                      .build();
  pipeline->activate();
  pipeline->close();

  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "erased-first.added",
          "erased-second.added",
          "erased-first.active",
          "erased-second.active",
          "erased-second.inactive",
          "erased-first.inactive",
          "erased-second.removed",
          "erased-first.removed"}));
}

TEST(StaticPipelineTest, TypedDeactivateAfterSpliceCrossesIt) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextInbound<DeactivateOnReadHandler>(second_static_tag, &trace)
          .build();
  pipeline->activate();
  trace.clear();

  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "typed-first.read",
          "erased.read",
          "typed.read",
          "typed.inactive",
          "erased.inactive",
          "typed-first.inactive"}));
}

HANDLER_TAG(third_static);

TEST(StaticPipelineTest, TypedDeactivateSkipsLaterTypedHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "erased"));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed-first")
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextInbound<DeactivateOnReadHandler>(second_static_tag, &trace)
          .addNextDuplex<TraceHandler>(third_static_tag, &trace, "typed-last")
          .build();
  pipeline->activate();
  trace.clear();

  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  EXPECT_THAT(
      trace,
      Eq(std::vector<std::string>{
          "typed-first.read",
          "erased.read",
          "typed.read",
          "typed.inactive",
          "erased.inactive",
          "typed-first.inactive"}));
}

TEST(StaticPipelineTest, EventsHonorOrderAcrossErasedHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<int> order;
  order.reserve(4);
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<OrderedPublisher>(
          first_erased_static_tag.id, &order, 2));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<OrderedSubscriber>(
          second_erased_static_tag.id, &order, 3));

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<OrderedSubscriber>(first_static_tag, &order, 1)
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextInbound<OrderedSubscriber>(second_static_tag, &order, 4)
          .build();

  auto publisher = PipelineRef(*pipeline).bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  EXPECT_THAT(order, ElementsAre(4, 3, 2, 1));

  order.clear();
  pipeline->activate();
  EXPECT_EQ(pipeline->fireRead(TypeErasedBox{}), Result::Success);
  EXPECT_THAT(order, ElementsAre(4, 3, 2, 1));
}

HANDLER_TAG(empty_subscriptions_erased_static);

class EmptySubscriptionsTraceHandler : public TraceHandler {
 public:
  using TraceHandler::TraceHandler;
  using SubscribedEvents = Events<>;
};

TEST(StaticPipelineTest, EventsPassErasedHandlersThatSubscribeToNothing) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  std::vector<int> order;

  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "no set"));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<OrderedSubscriber>(
          second_erased_static_tag.id, &order, 1));
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<EmptySubscriptionsTraceHandler>(
          empty_subscriptions_erased_static_tag.id, &trace, "empty set"));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addStaticHandlers(std::move(erasedHandlers))
                      .build();

  auto publisher = PipelineRef(*pipeline).bindEvents<Events<ValueEvent>>();
  publisher.fire<ValueEvent>(23);
  publisher.fire<ValueEvent>(24);

  EXPECT_THAT(order, ElementsAre(1, 1));
}

TEST(StaticPipelineTest, RejectsDuplicateHandlerIds) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  std::vector<detail::ErasedStaticHandler> duplicateTypedId;
  duplicateTypedId.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_static_tag.id, &trace, "erased"));
  EXPECT_THROW(
      (StaticPipelineBuilder<
           StaticHeadHandler,
           StaticTailHandler,
           TestAllocator>(EvbExecutionDomain(eventBase))
           .setHead(&head)
           .setTail(&tail)
           .setAllocator(&allocator)
           .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed")
           .addStaticHandlers(std::move(duplicateTypedId))
           .build()),
      std::invalid_argument);

  std::vector<detail::ErasedStaticHandler> duplicateErasedIds;
  duplicateErasedIds.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "first"));
  duplicateErasedIds.push_back(
      detail::makeErasedStaticHandler<TraceHandler>(
          first_erased_static_tag.id, &trace, "second"));
  auto builder = StaticPipelineBuilder<
      StaticHeadHandler,
      StaticTailHandler,
      TestAllocator>(EvbExecutionDomain(eventBase));
  builder.setHead(&head).setTail(&tail).setAllocator(&allocator);
  EXPECT_THROW(
      std::move(builder)
          .addStaticHandlers(std::move(duplicateErasedIds))
          .build(),
      std::invalid_argument);
}

TEST(StaticPipelineTest, RejectsRepeatedIdAmong63ErasedHandlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;

  // Fills the pipeline with 63 erased handlers, and the last one repeats the
  // first one's ID.
  auto buildWithRepeatedId = [&] {
    std::vector<detail::ErasedStaticSegment> segments;
    segments.reserve(32);
    for (std::size_t i = 0; i < 31; ++i) {
      segments.push_back(
          StaticSegmentBuilder<>()
              .addHandler<SegmentTraceHandler>(
                  static_cast<HandlerId>(2 * i + 1), &trace, "segment")
              .addHandler<SegmentTraceHandler>(
                  static_cast<HandlerId>(2 * i + 2), &trace, "segment")
              .build());
    }
    segments.push_back(
        StaticSegmentBuilder<>()
            .addHandler<SegmentTraceHandler>(HandlerId{1}, &trace, "repeated")
            .build());
    auto builder = StaticPipelineBuilder<
        StaticHeadHandler,
        StaticTailHandler,
        TestAllocator>(EvbExecutionDomain(eventBase));
    builder.setHead(&head).setTail(&tail).setAllocator(&allocator);
    return std::move(builder).addStaticSegments(std::move(segments)).build();
  };

  EXPECT_THAT([&] { buildWithRepeatedId(); }, Throws<std::invalid_argument>());
}

TEST(StaticPipelineTest, RejectsMoreThan63Handlers) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<std::string> trace;
  auto builderWithOneTypedHandler = [&] {
    return StaticPipelineBuilder<
               StaticHeadHandler,
               StaticTailHandler,
               TestAllocator>(EvbExecutionDomain(eventBase))
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator)
        .addNextDuplex<TraceHandler>(first_static_tag, &trace, "typed");
  };
  auto buildWithErasedHandlers = [&](std::size_t count) {
    std::vector<detail::ErasedStaticHandler> erasedHandlers;
    erasedHandlers.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      erasedHandlers.push_back(
          detail::makeErasedStaticHandler<TraceHandler>(
              static_cast<HandlerId>(i + 1), &trace, "erased"));
    }
    return builderWithOneTypedHandler()
        .addStaticHandlers(std::move(erasedHandlers))
        .build();
  };
  auto buildWithTwoHandlerSegments = [&](std::size_t count) {
    std::vector<detail::ErasedStaticSegment> segments;
    segments.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      segments.push_back(
          StaticSegmentBuilder<>()
              .addHandler<SegmentTraceHandler>(
                  static_cast<HandlerId>(2 * i + 1), &trace, "segment")
              .addHandler<SegmentTraceHandler>(
                  static_cast<HandlerId>(2 * i + 2), &trace, "segment")
              .build());
    }
    return builderWithOneTypedHandler()
        .addStaticSegments(std::move(segments))
        .build();
  };

  EXPECT_THAT(buildWithErasedHandlers(62)->handlerCount(), Eq(63));
  EXPECT_THAT(
      [&] { buildWithErasedHandlers(63); }, Throws<std::length_error>());
  EXPECT_THAT(buildWithTwoHandlerSegments(31)->handlerCount(), Eq(63));
  EXPECT_THAT(
      [&] { buildWithTwoHandlerSegments(32); }, Throws<std::length_error>());
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
