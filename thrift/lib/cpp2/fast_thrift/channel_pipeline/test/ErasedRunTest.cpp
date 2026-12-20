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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticSegmentBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/detail/ErasedRun.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>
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

constexpr auto kNeverStopped = [] { return false; };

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
// for read ready but not for write ready. It records the handler index that
// its context reports when it is added.
class InboundOnlyHandler {
 public:
  explicit InboundOnlyHandler(std::vector<std::size_t>* indices)
      : indices_(indices) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    indices_->push_back(ctx.handlerIndex());
  }
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    return Result::Success;
  }
  template <typename Context>
  void onException(Context&, folly::exception_wrapper&&) noexcept {}
  template <typename Context>
  void onReadReady(Context&) noexcept {}

 private:
  std::vector<std::size_t>* indices_;
};

template <typename>
using SegmentInboundOnlyHandler = InboundOnlyHandler;

// Records each call from the run into typed code with its template argument:
// the typed index that a read or an exception enters, and for a write the
// count of typed handlers before the run, so the write enters index count - 1.
class TypedCodeRecorder {
 public:
  explicit TypedCodeRecorder(std::vector<std::string>* calls) : calls_(calls) {}

  template <std::size_t Index>
  Result fireReadTypedAt(TypeErasedBox&&) noexcept {
    record("typed.read@" + std::to_string(Index));
    return Result::Success;
  }
  template <std::size_t Count>
  Result fireWriteTypedAt(TypeErasedBox&&) noexcept {
    record("typed.write@" + std::to_string(Count));
    return Result::Success;
  }
  template <std::size_t Index>
  void fireExceptionTypedAt(folly::exception_wrapper&&) noexcept {
    record("typed.exception@" + std::to_string(Index));
  }

 protected:
  void record(std::string call) const noexcept {
    calls_->push_back(std::move(call));
  }

 private:
  std::vector<std::string>* calls_;
};

// A pipeline for the run's context table. It records each call from the table,
// and its run is the handler run that it gets.
class RecordingPipeline : public TypedCodeRecorder {
 public:
  using HandlerRun = detail::ErasedRun<detail::ErasedStaticHandlersAt<1>>;

  class Guard {
   public:
    explicit Guard(RecordingPipeline*) noexcept {}
  };

  RecordingPipeline(
      std::vector<std::string>* calls,
      folly::EventBase& eventBase,
      HandlerRun run)
      : TypedCodeRecorder(calls), domain_(eventBase), run_(run) {}

  // PipelineRef needs these members. The table does not call them.
  Result fireRead(TypeErasedBox&&) noexcept { return Result::Success; }
  Result fireWrite(TypeErasedBox&&) noexcept { return Result::Success; }
  void fireException(folly::exception_wrapper&&) noexcept {}
  void activate() noexcept {}
  void deactivate() noexcept {}
  void onReadReady() noexcept {}
  void onWriteReady() noexcept {}
  BoundEventRoute bindEvent(EventKey key) noexcept {
    return BoundEventRoute{key};
  }

  HandlerRun erasedRun() noexcept { return run_; }
  template <std::size_t Index>
  void deactivateTypedHandlers() noexcept {
    record("typed.deactivate@" + std::to_string(Index));
  }
  void fireBoundEvent(BoundEventRoute, const void*) noexcept {
    record("event");
  }
  BytesPtr allocate(std::size_t size) noexcept {
    record("allocate " + std::to_string(size));
    return folly::IOBuf::create(size);
  }
  BytesPtr copyBuffer(const void* data, std::size_t size) noexcept {
    record("copyBuffer " + std::to_string(size));
    return folly::IOBuf::copyBuffer(data, size);
  }
  EvbExecutionDomain& executionDomain() noexcept { return domain_; }
  const EvbExecutionDomain& executionDomain() const noexcept { return domain_; }
  void close() noexcept { record("close"); }
  void awaitStaticWriteReady(std::size_t index) noexcept {
    record("awaitWriteReady@" + std::to_string(index));
  }
  void cancelStaticWriteReady(std::size_t index) noexcept {
    record("cancelWriteReady@" + std::to_string(index));
  }
  bool isAwaitingStaticWriteReady(std::size_t index) const noexcept {
    record("isAwaitingWriteReady@" + std::to_string(index));
    return true;
  }
  void awaitStaticReadReady(std::size_t index) noexcept {
    record("awaitReadReady@" + std::to_string(index));
  }
  void cancelStaticReadReady(std::size_t index) noexcept {
    record("cancelReadReady@" + std::to_string(index));
  }
  bool isAwaitingStaticReadReady(std::size_t index) const noexcept {
    record("isAwaitingReadReady@" + std::to_string(index));
    return false;
  }

 private:
  EvbExecutionDomain domain_;
  HandlerRun run_;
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
// and the segment run holds the two segments of makeRecordingSegments(). The
// pipeline's run is the handler run.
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
  folly::EventBase eventBase_;
  RecordingPipeline pipeline_{&calls_, eventBase_, handlerRun_};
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
  std::vector<std::size_t> indices;
  std::vector<detail::ErasedStaticHandler> erased;
  erased.reserve(3);
  erased.push_back(
      detail::makeErasedStaticHandler<InboundOnlyHandler>(kIds[0], &indices));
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
  handlerRun_.callStaticHandlersAdded(kNeverStopped);
  handlerRun_.activateStaticHandlers(kNeverStopped);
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

TEST_F(ErasedRunTest, BindsEachContextToItsLogicalIndex) {
  std::vector<std::size_t> indices;
  std::vector<detail::ErasedStaticHandler> erased;
  erased.reserve(3);
  for (std::size_t i = 0; i < 3; ++i) {
    erased.push_back(
        detail::makeErasedStaticHandler<InboundOnlyHandler>(kIds[i], &indices));
  }
  detail::ErasedStaticHandlerStorage<true> handlers(std::move(erased));
  detail::ErasedRun<detail::ErasedStaticHandlersAt<1>> run(
      handlers, noSegments_);
  std::vector<detail::ErasedStaticSegment> built;
  built.reserve(2);
  built.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentInboundOnlyHandler>(kIds[0], &indices)
          .addHandler<SegmentInboundOnlyHandler>(kIds[1], &indices)
          .build());
  built.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentInboundOnlyHandler>(kIds[2], &indices)
          .addHandler<SegmentInboundOnlyHandler>(kIds[3], &indices)
          .addHandler<SegmentInboundOnlyHandler>(kIds[4], &indices)
          .build());
  detail::ErasedStaticSegmentStorage<true> segments(std::move(built));
  // A segment handler reports its position in the run. That position is its
  // logical index only when the run starts at typed index 0.
  detail::ErasedRun<detail::ErasedStaticSegmentsAt<0>> segmentRun(
      noHandlers_, segments);

  run.bindStaticHandlerContexts(&pipeline_);
  segmentRun.bindStaticHandlerContexts(&pipeline_);
  run.callStaticHandlersAdded(kNeverStopped);
  segmentRun.callStaticHandlersAdded(kNeverStopped);

  const std::vector<std::size_t> expected{1, 2, 3, 0, 1, 2, 3, 4};
  EXPECT_THAT(indices, Eq(expected));
}

TEST_F(ErasedRunTest, ContextTableCrossesThroughTheRun) {
  const detail::StaticHandlerContextOps& ops =
      RecordingPipeline::HandlerRun::staticHandlerContextOps<
          RecordingPipeline>();
  const auto error = [] {
    return folly::make_exception_wrapper<std::runtime_error>("failed");
  };

  std::vector<Result> results;
  results.push_back(ops.fireRead(&pipeline_, 0, TypeErasedBox{1}));
  results.push_back(ops.fireWrite(&pipeline_, 0, TypeErasedBox{1}));
  results.push_back(ops.fireWrite(&pipeline_, 2, TypeErasedBox{1}));
  ops.fireException(&pipeline_, 2, error());
  results.push_back(ops.fireReadAfterSegment(&pipeline_, 0, TypeErasedBox{1}));
  results.push_back(
      ops.fireWriteBeforeSegment(&pipeline_, 0, TypeErasedBox{1}));
  ops.fireExceptionAfterSegment(&pipeline_, 0, error());
  ops.deactivate(&pipeline_, 1);

  const std::vector<std::string> expected{
      "handler1.read",
      "typed.write@1",
      "handler1.write",
      "typed.exception@1",
      "typed.read@1",
      "typed.write@1",
      "typed.exception@1",
      "handler1.inactive",
      "handler0.inactive",
      "typed.deactivate@1"};
  EXPECT_THAT(ops.handlerId(&pipeline_, 2), Eq(kIds[2]));
  EXPECT_THAT(ops.handlerIndex(&pipeline_, 2), Eq(std::size_t{3}));
  EXPECT_THAT(results, Each(Eq(Result::Success)));
  EXPECT_THAT(calls_, Eq(expected));
}

TEST_F(ErasedRunTest, ContextTableCallsThePipeline) {
  const detail::StaticHandlerContextOps& ops =
      RecordingPipeline::HandlerRun::staticHandlerContextOps<
          RecordingPipeline>();
  const int value = 7;
  const char data[] = "abc";

  ops.fireEvent(&pipeline_, eventKey<ValueEvent>(), &value);
  EXPECT_THAT(ops.allocate(&pipeline_, 16), NotNull());
  EXPECT_THAT(ops.copyBuffer(&pipeline_, data, 3), NotNull());
  ops.close(&pipeline_);
  ops.awaitWriteReady(&pipeline_, 2);
  ops.cancelAwaitWriteReady(&pipeline_, 2);
  const bool awaitingWrite = ops.isAwaitingWriteReady(&pipeline_, 2);
  ops.awaitReadReady(&pipeline_, 0);
  ops.cancelAwaitReadReady(&pipeline_, 0);
  const bool awaitingRead = ops.isAwaitingReadReady(&pipeline_, 0);

  bool postedTaskRanInDomainThread = false;
  ops.post(&pipeline_, [&] {
    postedTaskRanInDomainThread = ops.inRunningDomainThread(&pipeline_);
  });
  eventBase_.loopOnce();

  const std::vector<std::string> expected{
      "event",
      "allocate 16",
      "copyBuffer 3",
      "close",
      "awaitWriteReady@2",
      "cancelWriteReady@2",
      "isAwaitingWriteReady@2",
      "awaitReadReady@0",
      "cancelReadReady@0",
      "isAwaitingReadReady@0"};
  EXPECT_THAT(calls_, Eq(expected));
  EXPECT_THAT(awaitingWrite, IsTrue());
  EXPECT_THAT(awaitingRead, IsFalse());
  EXPECT_THAT(postedTaskRanInDomainThread, IsTrue());
  EXPECT_THAT(ops.inRunningDomainThread(&pipeline_), IsFalse());
  EXPECT_THAT(ops.pipeline(&pipeline_), Eq(PipelineRef(pipeline_)));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
