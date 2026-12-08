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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <string>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

struct ValueEvent : EventTag<int> {};
struct SignalEvent : EventTag<> {};

HANDLER_TAG(segment_recorder);
HANDLER_TAG(typed_recorder);
HANDLER_TAG(erased_recorder);

// Records each event it gets as "<name>.signal" or "<name>.value <payload>".
class EventRecorder {
 public:
  using SubscribedEvents = Events<ValueEvent, SignalEvent>;

  EventRecorder(std::vector<std::string>* trace, std::string name)
      : trace_(trace), name_(std::move(name)) {}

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
  void on(Context&) noexcept {
    trace_->push_back(name_ + ".signal");
  }
  template <PipelineEvent E, typename Context>
  void on(Context&, int value) noexcept {
    trace_->push_back(name_ + ".value " + std::to_string(value));
  }

 private:
  std::vector<std::string>* trace_;
  std::string name_;
};

template <typename>
using SegmentEventRecorder = EventRecorder;

// An EventRecorder whose on<E> can throw.
class ThrowingEventRecorder : public EventRecorder {
 public:
  using EventRecorder::EventRecorder;

  template <PipelineEvent E, typename Context>
  void on(Context&) {}
  template <PipelineEvent E, typename Context>
  void on(Context&, int) {}
};

template <typename>
using SegmentThrowingEventRecorder = ThrowingEventRecorder;

template <template <typename> typename... H>
concept SegmentDeliversEvents = requires(
    detail::TypedStaticSegment<detail::StaticSegmentEntry<H>...>& segment) {
  segment.fireEvent(0, eventKey<SignalEvent>(), nullptr);
};

static_assert(SegmentDeliversEvents<SegmentEventRecorder>);
static_assert(!SegmentDeliversEvents<SegmentThrowingEventRecorder>);
static_assert(
    !SegmentDeliversEvents<SegmentEventRecorder, SegmentThrowingEventRecorder>);

TEST(StaticPipelineEventTest, TypedSegmentHandlerGetsEachSubscribedEventOnce) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentEventRecorder>(
              segment_recorder_tag.id, &trace, "segment")
          .build());

  auto pipeline = StaticPipelineBuilder<NoPipelineEndpoint, NoPipelineEndpoint>(
                      EvbExecutionDomain{eventBase})
                      .setAllocator(&allocator)
                      .addStaticSegments(std::move(segments))
                      .build();

  auto publisher = pipeline->bindEvents<Events<ValueEvent, SignalEvent>>();
  publisher.fire<SignalEvent>();
  publisher.fire<ValueEvent>(7);

  EXPECT_THAT(trace, ElementsAre("segment.signal", "segment.value 7"));
}

TEST(StaticPipelineEventTest, ErasedHandlersAtTheHeadEndGetEventsLast) {
  folly::EventBase eventBase;
  SimpleBufferAllocator allocator;
  std::vector<std::string> trace;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<EventRecorder>(
          erased_recorder_tag.id, &trace, "erased"));

  auto pipeline =
      StaticPipelineBuilder<NoPipelineEndpoint, NoPipelineEndpoint>(
          EvbExecutionDomain{eventBase})
          .setAllocator(&allocator)
          .addStaticHandlers(std::move(erasedHandlers))
          .addNextInbound<EventRecorder>(typed_recorder_tag, &trace, "typed")
          .build();

  // Events go from the tail to the head, and the erased handlers sit before
  // the first typed handler.
  auto publisher = pipeline->bindEvents<Events<SignalEvent>>();
  publisher.fire<SignalEvent>();

  EXPECT_THAT(trace, ElementsAre("typed.signal", "erased.signal"));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
