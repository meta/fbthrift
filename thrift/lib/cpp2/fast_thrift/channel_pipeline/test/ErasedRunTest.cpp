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

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedRun.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/ExceptionWrapper.h>
#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <array>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

constexpr std::array<HandlerId, 5> kIds{11, 12, 13, 14, 15};

// Records each call with its own name. It never forwards a call, so it works
// without a bound context.
class RecordingHandler {
 public:
  using SubscribedEvents = Events<ValueEvent>;

  RecordingHandler(std::vector<std::string>* calls, std::string name)
      : calls_(calls), name_(std::move(name)) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {
    record("added");
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {
    record("removed");
  }
  template <typename Context>
  void onPipelineActive(Context&) noexcept {
    record("active");
  }
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {
    record("inactive");
  }
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    record("read");
    return Result::Success;
  }
  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&&) noexcept {
    record("write");
    return Result::Success;
  }
  template <typename Context>
  void onException(Context&, folly::exception_wrapper&&) noexcept {
    record("exception");
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {
    record("writeReady");
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {
    record("readReady");
  }
  template <PipelineEvent E, typename Context>
  void on(Context&, const typename E::Payload&) noexcept {
    record("event");
  }

 private:
  void record(const char* call) noexcept {
    calls_->push_back(name_ + "." + call);
  }

  std::vector<std::string>* calls_;
  std::string name_;
};

template <typename>
using SegmentRecordingHandler = RecordingHandler;

// An inbound handler with onReadReady() and no onWriteReady(), so it can wait
// for read ready but not for write ready.
class InboundOnlyHandler {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  template <typename Context>
  void onException(Context&, folly::exception_wrapper&&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}
};

// Records each call from the run into typed code with its template argument:
// the typed index that a read or an exception enters, and for a write the
// count of typed handlers before the run, so the write enters index count - 1.
class TypedCodeRecorder {
 public:
  explicit TypedCodeRecorder(std::vector<std::string>* calls) : calls_(calls) {}

  template <std::size_t Index>
  Result fireReadTypedAt(TypeErasedBox&&) noexcept {
    calls_->push_back("typed.read@" + std::to_string(Index));
    return Result::Success;
  }
  template <std::size_t Count>
  Result fireWriteTypedAt(TypeErasedBox&&) noexcept {
    calls_->push_back("typed.write@" + std::to_string(Count));
    return Result::Success;
  }
  template <std::size_t Index>
  void fireExceptionTypedAt(folly::exception_wrapper&&) noexcept {
    calls_->push_back("typed.exception@" + std::to_string(Index));
  }

 private:
  std::vector<std::string>* calls_;
};

// Three recording handlers, named handler0 to handler2.
std::vector<detail::ErasedStaticHandler> makeRecordingHandlers(
    std::vector<std::string>* calls) {
  std::vector<detail::ErasedStaticHandler> handlers;
  handlers.reserve(3);
  for (std::size_t i = 0; i < 3; ++i) {
    handlers.push_back(
        detail::makeErasedStaticHandler<RecordingHandler>(
            kIds[i], calls, "handler" + std::to_string(i)));
  }
  return handlers;
}

// A segment of two recording handlers, then a segment of three.
std::vector<detail::ErasedStaticSegment> makeRecordingSegments(
    std::vector<std::string>* calls) {
  std::vector<detail::ErasedStaticSegment> segments;
  segments.reserve(2);
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentRecordingHandler>(kIds[0], calls, "first.0")
          .addHandler<SegmentRecordingHandler>(kIds[1], calls, "first.1")
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentRecordingHandler>(kIds[2], calls, "second.0")
          .addHandler<SegmentRecordingHandler>(kIds[3], calls, "second.1")
          .addHandler<SegmentRecordingHandler>(kIds[4], calls, "second.2")
          .build());
  return segments;
}

// Both runs sit at typed index 1. The handler run holds handler0 to handler2,
// and the segment run holds the two segments of makeRecordingSegments().
class ErasedRunTest : public Test {
 protected:
  std::vector<std::string> calls_;
  detail::ErasedStaticHandlerStorage<true> handlers_{
      makeRecordingHandlers(&calls_)};
  detail::ErasedStaticSegmentStorage<false> noSegments_{{}};
  detail::ErasedStaticHandlerStorage<false> noHandlers_{{}};
  detail::ErasedStaticSegmentStorage<true> segments_{
      makeRecordingSegments(&calls_)};
  detail::ErasedRun<detail::ErasedStaticHandlersAt<1>> handlerRun_{
      handlers_, noSegments_};
  detail::ErasedRun<detail::ErasedStaticSegmentsAt<1>> segmentRun_{
      noHandlers_, segments_};
};

TEST_F(ErasedRunTest, DispatchesToErasedHandlerByIndex) {
  std::vector<HandlerId> ids;
  const int value = 7;
  for (std::size_t i = 0; i < 3; ++i) {
    ids.push_back(handlerRun_.staticHandlerId(i));
    EXPECT_THAT(
        handlerRun_.staticOnRead(i, TypeErasedBox{1}), Eq(Result::Success));
    EXPECT_THAT(
        handlerRun_.staticOnWrite(i, TypeErasedBox{1}), Eq(Result::Success));
    handlerRun_.staticOnException(
        i, folly::make_exception_wrapper<std::runtime_error>("failed"));
    handlerRun_.staticOnWriteReady(i);
    handlerRun_.staticOnReadReady(i);
    handlerRun_.staticOnPipelineActive(i);
    handlerRun_.staticOnPipelineInactive(i);
    handlerRun_.staticHandlerAdded(i);
    handlerRun_.staticHandlerRemoved(i);
    handlerRun_.staticFireEvent(i, eventKey<ValueEvent>(), &value);
  }

  std::vector<std::string> expected;
  for (const char* name : {"handler0", "handler1", "handler2"}) {
    for (const char* call :
         {"read",
          "write",
          "exception",
          "writeReady",
          "readReady",
          "active",
          "inactive",
          "added",
          "removed",
          "event"}) {
      expected.push_back(std::string(name) + "." + call);
    }
  }
  EXPECT_THAT(ids, ElementsAre(kIds[0], kIds[1], kIds[2]));
  EXPECT_THAT(calls_, Eq(expected));
}

TEST_F(ErasedRunTest, ReportsReadyCapabilityPerHandler) {
  std::vector<detail::ErasedStaticHandler> erased;
  erased.reserve(3);
  erased.push_back(
      detail::makeErasedStaticHandler<InboundOnlyHandler>(kIds[0]));
  // It has onWriteReady() and no onReadReady(), so it can wait for write
  // ready only.
  erased.push_back(
      detail::makeErasedStaticHandler<AwaitBeforeForwardHandler>(
          kIds[1], &calls_));
  erased.push_back(
      detail::makeErasedStaticHandler<RecordingHandler>(
          kIds[2], &calls_, "duplex"));
  detail::ErasedStaticHandlerStorage<true> handlers(std::move(erased));
  detail::ErasedRun<detail::ErasedStaticHandlersAt<0>> run(
      handlers, noSegments_);

  std::vector<std::pair<bool, bool>> writeAndReadReady;
  writeAndReadReady.reserve(3);
  for (std::size_t i = 0; i < 3; ++i) {
    writeAndReadReady.emplace_back(
        run.staticHandlesWriteReady(i), run.staticHandlesReadReady(i));
  }

  EXPECT_THAT(
      writeAndReadReady,
      ElementsAre(Pair(false, true), Pair(true, false), Pair(true, true)));
}

TEST_F(ErasedRunTest, WalksSegmentsByLogicalIndex) {
  std::vector<HandlerId> ids;
  for (std::size_t i = 0; i < kIds.size(); ++i) {
    ids.push_back(segmentRun_.staticHandlerId(i));
    EXPECT_THAT(
        segmentRun_.staticOnRead(i, TypeErasedBox{1}), Eq(Result::Success));
    EXPECT_THAT(
        segmentRun_.staticOnWrite(i, TypeErasedBox{1}), Eq(Result::Success));
  }

  EXPECT_THAT(ids, ElementsAreArray(kIds));
  EXPECT_THAT(
      calls_,
      ElementsAre(
          "first.0.read",
          "first.0.write",
          "first.1.read",
          "first.1.write",
          "second.0.read",
          "second.0.write",
          "second.1.read",
          "second.1.write",
          "second.2.read",
          "second.2.write"));
}

TEST_F(ErasedRunTest, MapsTypedIndicesAroundTheRun) {
  const std::vector<std::size_t> logicalIndices{
      handlerRun_.logicalHandlerIndex<0>(),
      handlerRun_.logicalHandlerIndex<1>(),
      handlerRun_.logicalHandlerIndex<2>()};
  std::vector<bool> inRun;
  inRun.reserve(6);
  for (std::size_t i = 0; i < 6; ++i) {
    inRun.push_back(handlerRun_.isStaticHandlerIndex(i));
  }

  const std::vector<std::size_t> expectedIndices{0, 4, 5};
  EXPECT_THAT(handlerRun_.staticHandlerCount(), Eq(std::size_t{3}));
  EXPECT_THAT(segmentRun_.staticHandlerCount(), Eq(std::size_t{5}));
  EXPECT_THAT(logicalIndices, Eq(expectedIndices));
  EXPECT_THAT(inRun, ElementsAre(false, true, true, true, false, false));
  EXPECT_THAT(handlerRun_.findStaticHandler(kIds[2]), Optional(std::size_t{2}));
  EXPECT_THAT(handlerRun_.findStaticHandler(99), Eq(std::nullopt));
}

TEST_F(ErasedRunTest, CrossesIntoTypedCodeAtTheRunEnds) {
  TypedCodeRecorder pipeline(&calls_);
  const auto error = [] {
    return folly::make_exception_wrapper<std::runtime_error>("failed");
  };

  std::vector<Result> results;
  for (const std::size_t index : {1, 3}) {
    results.push_back(handlerRun_.fireReadFromStaticHandler(
        pipeline, index, TypeErasedBox{1}));
  }
  for (const std::size_t count : {2, 0}) {
    results.push_back(handlerRun_.fireWriteFromStaticHandler(
        pipeline, count, TypeErasedBox{1}));
  }
  for (const std::size_t index : {0, 3}) {
    handlerRun_.fireExceptionFromStaticHandler(pipeline, index, error());
  }
  for (const std::size_t segment : {0, 1}) {
    results.push_back(
        segmentRun_.fireReadAfterSegment(pipeline, segment, TypeErasedBox{1}));
  }
  for (const std::size_t segment : {1, 0}) {
    results.push_back(segmentRun_.fireWriteBeforeSegment(
        pipeline, segment, TypeErasedBox{1}));
  }
  for (const std::size_t segment : {0, 1}) {
    segmentRun_.fireExceptionAfterSegment(pipeline, segment, error());
  }

  const std::vector<std::string> expected{
      "handler1.read",
      "typed.read@1",
      "handler1.write",
      "typed.write@1",
      "handler0.exception",
      "typed.exception@1",
      "second.0.read",
      "typed.read@1",
      "first.1.write",
      "typed.write@1",
      "second.0.exception",
      "typed.exception@1"};
  EXPECT_THAT(results, Each(Eq(Result::Success)));
  EXPECT_THAT(calls_, Eq(expected));
}

TEST_F(ErasedRunTest, RunsLifecycleLoopsInOrder) {
  handlerRun_.callStaticHandlersAdded();
  handlerRun_.activateStaticHandlers();
  handlerRun_.deactivateStaticHandlersFrom(2);
  handlerRun_.callStaticHandlersRemoved();

  const std::vector<std::string> expected{
      "handler0.added",
      "handler1.added",
      "handler2.added",
      "handler0.active",
      "handler1.active",
      "handler2.active",
      "handler1.inactive",
      "handler0.inactive",
      "handler2.removed",
      "handler1.removed",
      "handler0.removed"};
  EXPECT_THAT(calls_, Eq(expected));
}

TEST_F(ErasedRunTest, FansOutEventsInTheGivenOrder) {
  const int value = 7;
  handlerRun_.dispatchStaticHandlerEvents<EventOrder::TailToHead>(
      eventKey<ValueEvent>(), &value);
  handlerRun_.dispatchStaticHandlerEvents<EventOrder::HeadToTail>(
      eventKey<ValueEvent>(), &value);

  const std::vector<std::string> expected{
      "handler2.event",
      "handler1.event",
      "handler0.event",
      "handler0.event",
      "handler1.event",
      "handler2.event"};
  EXPECT_THAT(calls_, Eq(expected));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
