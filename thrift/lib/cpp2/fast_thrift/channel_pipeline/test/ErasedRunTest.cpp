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

TEST(ErasedRunTest, DispatchesToErasedHandlerByIndex) {
  std::vector<std::string> calls;
  std::vector<detail::ErasedStaticHandler> erased;
  erased.reserve(3);
  for (std::size_t i = 0; i < 3; ++i) {
    erased.push_back(
        detail::makeErasedStaticHandler<RecordingHandler>(
            kIds[i], &calls, "handler" + std::to_string(i)));
  }
  detail::ErasedStaticHandlerStorage<true> handlers(std::move(erased));
  detail::ErasedStaticSegmentStorage<false> noSegments({});
  detail::ErasedRun<detail::ErasedStaticHandlersAt<0>> run(
      handlers, noSegments);

  std::vector<HandlerId> ids;
  const int value = 7;
  for (std::size_t i = 0; i < 3; ++i) {
    ids.push_back(run.staticHandlerId(i));
    EXPECT_THAT(run.staticOnRead(i, TypeErasedBox{1}), Eq(Result::Success));
    EXPECT_THAT(run.staticOnWrite(i, TypeErasedBox{1}), Eq(Result::Success));
    run.staticOnException(
        i, folly::make_exception_wrapper<std::runtime_error>("failed"));
    run.staticOnWriteReady(i);
    run.staticOnReadReady(i);
    run.staticOnPipelineActive(i);
    run.staticOnPipelineInactive(i);
    run.staticHandlerAdded(i);
    run.staticHandlerRemoved(i);
    run.staticFireEvent(i, eventKey<ValueEvent>(), &value);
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
  EXPECT_THAT(calls, Eq(expected));
}

TEST(ErasedRunTest, ReportsReadyCapabilityPerHandler) {
  std::vector<std::string> calls;
  std::vector<detail::ErasedStaticHandler> erased;
  erased.reserve(3);
  erased.push_back(
      detail::makeErasedStaticHandler<InboundOnlyHandler>(kIds[0]));
  // It has onWriteReady() and no onReadReady(), so it can wait for write
  // ready only.
  erased.push_back(
      detail::makeErasedStaticHandler<AwaitBeforeForwardHandler>(
          kIds[1], &calls));
  erased.push_back(
      detail::makeErasedStaticHandler<RecordingHandler>(
          kIds[2], &calls, "duplex"));
  detail::ErasedStaticHandlerStorage<true> handlers(std::move(erased));
  detail::ErasedStaticSegmentStorage<false> noSegments({});
  detail::ErasedRun<detail::ErasedStaticHandlersAt<0>> run(
      handlers, noSegments);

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

TEST(ErasedRunTest, WalksSegmentsByLogicalIndex) {
  std::vector<std::string> calls;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.reserve(2);
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentRecordingHandler>(kIds[0], &calls, "first.0")
          .addHandler<SegmentRecordingHandler>(kIds[1], &calls, "first.1")
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentRecordingHandler>(kIds[2], &calls, "second.0")
          .addHandler<SegmentRecordingHandler>(kIds[3], &calls, "second.1")
          .addHandler<SegmentRecordingHandler>(kIds[4], &calls, "second.2")
          .build());
  detail::ErasedStaticHandlerStorage<false> noHandlers({});
  detail::ErasedStaticSegmentStorage<true> segmentStorage(std::move(segments));
  detail::ErasedRun<detail::ErasedStaticSegmentsAt<0>> run(
      noHandlers, segmentStorage);

  std::vector<HandlerId> ids;
  for (std::size_t i = 0; i < kIds.size(); ++i) {
    ids.push_back(run.staticHandlerId(i));
    EXPECT_THAT(run.staticOnRead(i, TypeErasedBox{1}), Eq(Result::Success));
    EXPECT_THAT(run.staticOnWrite(i, TypeErasedBox{1}), Eq(Result::Success));
  }

  EXPECT_THAT(ids, ElementsAreArray(kIds));
  EXPECT_THAT(
      calls,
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

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
