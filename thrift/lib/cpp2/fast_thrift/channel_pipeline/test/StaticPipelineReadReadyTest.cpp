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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>

#include <array>
#include <cstddef>
#include <deque>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

// A head handler that records "head" when it gets read-ready, so that a test
// can see when the pass notifies the head.
class ReadReadyRecordingStaticHead : public StaticHeadHandler {
 public:
  explicit ReadReadyRecordingStaticHead(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  void onReadReady() noexcept { readiness_->emplace_back("head"); }

 private:
  std::vector<std::string>* readiness_;
};

HANDLER_TAG(third_erased_static);
HANDLER_TAG(read_ready_canceller_static);
HANDLER_TAG(read_ready_target_static);
HANDLER_TAG(read_ready_reentrant_static);

// An inbound-only handler: it has no onWriteReady(), and it asks for it on
// each read. It has onPipelineInactive() because a segment calls both
// lifecycle callbacks on each handler.
class InboundAwaitingWriteReady {
 public:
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
    ctx.awaitWriteReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
};

// An outbound-only handler: it has no onReadReady(), and it asks for it on
// each write. It has onPipelineActive() because a segment calls both
// lifecycle callbacks on each handler.
class OutboundAwaitingReadReady {
 public:
  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitReadReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
};

// An inbound-only handler that answers each read with a write, as in a
// request-response pipeline. It has onWriteReady(), and it waits for it when
// its write gets Backpressure. It has onPipelineInactive() because a segment
// calls both lifecycle callbacks on each handler.
class InboundResponder {
 public:
  explicit InboundResponder(std::vector<std::string>* events)
      : events_(events) {}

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
    const Result written = ctx.fireWrite(std::move(msg));
    if (written == Result::Backpressure) {
      events_->emplace_back("write backpressure");
      ctx.awaitWriteReady();
      return Result::Success;
    }
    return written;
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {}
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    events_->emplace_back("write ready");
    ctx.cancelAwaitWriteReady();
  }

 private:
  std::vector<std::string>* events_;
};

// The mirror of InboundResponder: an outbound-only handler that answers each
// write with a read. It has onReadReady(), and it waits for it when its read
// gets Backpressure. It has onPipelineActive() because a segment calls both
// lifecycle callbacks on each handler.
class OutboundResponder {
 public:
  explicit OutboundResponder(std::vector<std::string>* events)
      : events_(events) {}

  template <typename Context>
  void handlerAdded(Context&) noexcept {}
  template <typename Context>
  void handlerRemoved(Context&) noexcept {}
  template <typename Context>
  void onPipelineActive(Context&) noexcept {}
  template <typename Context>
  void onPipelineInactive(Context&) noexcept {}
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    const Result read = ctx.fireRead(std::move(msg));
    if (read == Result::Backpressure) {
      events_->emplace_back("read backpressure");
      ctx.awaitReadReady();
      return Result::Success;
    }
    return read;
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {}
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    events_->emplace_back("read ready");
    ctx.cancelAwaitReadReady();
  }

 private:
  std::vector<std::string>* events_;
};

// Waits for read-ready before it forwards a read, so it arms before every
// handler above it. It records its name when it wakes.
class AwaitBeforeForwardReader {
 public:
  AwaitBeforeForwardReader(
      std::vector<std::string>* readiness, std::string name)
      : readiness_(readiness), name_(std::move(name)) {}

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
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    readiness_->push_back(name_);
    ctx.cancelAwaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Holds every read and answers Backpressure until its first onReadReady(),
// which forwards what it holds.
class BlockedUntilReadReadyHandler {
 public:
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
    if (!blocked_) {
      return ctx.fireRead(std::move(msg));
    }
    held_.push_back(std::move(msg));
    ctx.awaitReadReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    blocked_ = false;
    ctx.cancelAwaitReadReady();
    for (TypeErasedBox& msg : held_) {
      (void)ctx.fireRead(std::move(msg));
    }
    held_.clear();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  bool blocked_{true};
  std::vector<TypeErasedBox> held_;
};

// Waits for read-ready before it forwards a read. When it wakes, it reads one
// more message and records the result of that read.
class ReadOnReadyHandler {
 public:
  explicit ReadOnReadyHandler(std::vector<Result>* results)
      : results_(results) {}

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
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.cancelAwaitReadReady();
    const Result result = ctx.fireRead(TypeErasedBox{2});
    results_->push_back(result);
    if (result == Result::Backpressure) {
      ctx.awaitReadReady();
    }
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<Result>* results_;
};

// Waits for read-ready before it forwards a read, and stays armed when it
// wakes, as a handler that is still blocked does. It records its name when it
// wakes.
class StaysArmedReader {
 public:
  StaysArmedReader(std::vector<std::string>* readiness, std::string name)
      : readiness_(readiness), name_(std::move(name)) {}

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
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context&) noexcept {
    readiness_->push_back(name_);
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Waits for read-ready before it forwards a read. When it wakes, it cancels and
// arms again, as a handler that is still blocked after its callback does. It
// counts its wakes, and after 3 it stops arming again, so that a pass that
// wakes it again cannot loop forever.
class ArmsAgainWhenWokenReader {
 public:
  explicit ArmsAgainWhenWokenReader(std::size_t* wakes) : wakes_(wakes) {}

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
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.cancelAwaitReadReady();
    if (++*wakes_ < 3) {
      ctx.awaitReadReady();
    }
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::size_t* wakes_;
};

// When it wakes, it stops waiting and makes the handler with first_static_tag
// wait for read-ready. It records its name when it wakes.
class ArmsTheReaderBelowHandler {
 public:
  explicit ArmsTheReaderBelowHandler(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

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
  void onReadReady(Context& ctx) noexcept {
    readiness_->emplace_back("above");
    ctx.cancelAwaitReadReady();
    ctx.pipeline()->context(first_static_tag)->awaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<std::string>* readiness_;
};

// Waits for read-ready before it forwards a read, and closes the pipeline when
// it wakes.
class ClosesOnReadReadyReader {
 public:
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
    ctx.awaitReadReady();
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.pipeline()->close();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
};

// Queues every read and waits for read-ready. When it wakes, it reads the
// queued messages on until a read returns Backpressure, and records each
// result.
class QueuedReaderHandler {
 public:
  explicit QueuedReaderHandler(std::vector<Result>* results)
      : results_(results) {}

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
    queued_.push_back(std::move(msg));
    ctx.awaitReadReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onReadReady(Context& ctx) noexcept {
    ctx.cancelAwaitReadReady();
    while (!queued_.empty()) {
      const Result result = ctx.fireRead(std::move(queued_.front()));
      queued_.pop_front();
      results_->push_back(result);
      if (result == Result::Backpressure) {
        ctx.awaitReadReady();
        break;
      }
    }
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  std::vector<Result>* results_;
  std::deque<TypeErasedBox> queued_;
};

class ReadReadyCanceller {
 public:
  explicit ReadReadyCanceller(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    ctx.awaitReadReady();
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
  void onReadReady(Context& ctx) noexcept {
    ++*calls_;
    ctx.pipeline()
        ->context(read_ready_target_static_tag)
        ->cancelAwaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* calls_;
};

class ReadReadyTarget {
 public:
  explicit ReadReadyTarget(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    ctx.awaitReadReady();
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
  void onReadReady(Context&) noexcept {
    ++*calls_;
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* calls_;
};

class ReentrantReadReadyHandler {
 public:
  explicit ReentrantReadReadyHandler(int* calls) : calls_(calls) {}

  template <typename Context>
  void handlerAdded(Context& ctx) noexcept {
    ctx.awaitReadReady();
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
  void onReadReady(Context& ctx) noexcept {
    ++*calls_;
    if (*calls_ == 1) {
      ctx.pipeline()->onReadReady();
    }
    ctx.cancelAwaitReadReady();
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }

 private:
  int* calls_;
};

TEST(StaticPipelineTest, ReadReadyCallbackCanCancelNextHandler) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int cancellerCalls = 0;
  int targetCalls = 0;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<ReadReadyTarget>(
                          read_ready_target_static_tag, &targetCalls)
                      .addNextInbound<ReadReadyCanceller>(
                          read_ready_canceller_static_tag, &cancellerCalls)
                      .build();

  pipeline->onReadReady();

  EXPECT_EQ(cancellerCalls, 1);
  EXPECT_EQ(targetCalls, 0);
}

TEST(StaticPipelineTest, DefersReentrantReadReadyDispatch) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  int calls = 0;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<ReentrantReadReadyHandler>(
                          read_ready_reentrant_static_tag, &calls)
                      .build();

  pipeline->onReadReady();

  EXPECT_EQ(calls, 1);
  EXPECT_FALSE(pipeline->hasPendingReadReady());
}

TEST(StaticPipelineTest, ReadReadyWakesHandlersFromTailToHead) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<AwaitBeforeForwardReader>(
          first_erased_static_tag.id, &readiness, "erased"));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<AwaitBeforeForwardReader>(
                          first_static_tag, &readiness, "first")
                      .addStaticHandlers(std::move(erasedHandlers))
                      .addNextInbound<AwaitBeforeForwardReader>(
                          second_static_tag, &readiness, "last")
                      .build();

  // The read reaches the handlers from the head toward the tail, so they arm
  // in the order first, erased, last.
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  EXPECT_THAT(readiness, ElementsAre("last", "erased", "first"));
}

TEST(StaticPipelineTest, FreedHandlerLetsHandlerBelowReadInSamePass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<ReadOnReadyHandler>(first_static_tag, &results)
          .addNextInbound<BlockedUntilReadReadyHandler>(second_static_tag)
          .build();

  // The reader below arms before the blocked handler does.
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Backpressure));
  pipeline->onReadReady();

  EXPECT_THAT(
      std::tuple(results, tail.readCount(), pipeline->hasPendingReadReady()),
      Eq(std::tuple(std::vector{Result::Success}, std::size_t{2}, false)));
}

TEST(StaticPipelineTest, ReaderArmedBehindThePassWakesInTheNextPass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<QueuedReaderHandler>(first_static_tag, &results)
          .addNextInbound<BlockedUntilReadReadyHandler>(second_static_tag)
          .build();
  // The reader below queues two messages. The handler above does not wait when
  // the pass starts.
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Backpressure));
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{2}), Eq(Result::Backpressure));

  // The reader wakes and reads into the handler above, which holds the message
  // and starts to wait behind the pass. The pass does not wake it again and
  // notifies the head.
  pipeline->onReadReady();
  const auto afterPass = std::tuple(
      results,
      tail.readCount(),
      pipeline->hasPendingReadReady(),
      head.readReadyCount());
  // The next pass wakes the handler above and then the reader.
  pipeline->onReadReady();

  EXPECT_THAT(
      std::tuple(
          afterPass,
          results,
          tail.readCount(),
          pipeline->hasPendingReadReady(),
          head.readReadyCount()),
      Eq(std::tuple(
          std::tuple(
              std::vector{Result::Backpressure},
              std::size_t{0},
              true,
              std::size_t{1}),
          std::vector{Result::Backpressure, Result::Success},
          std::size_t{2},
          false,
          std::size_t{2})));
}

TEST(StaticPipelineTest, ReaderThatArmsAgainInItsCallbackWakesOncePerPass) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::size_t wakes = 0;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextInbound<ArmsAgainWhenWokenReader>(first_static_tag, &wakes)
          .build();

  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  EXPECT_THAT(
      std::tuple(wakes, head.readReadyCount(), pipeline->hasPendingReadReady()),
      Eq(std::tuple(std::size_t{1}, std::size_t{1}, true)));
}

TEST(StaticPipelineTest, ReaderArmedBelowThePassWakesInIt) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  ReadReadyRecordingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      ReadReadyRecordingStaticHead,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<AwaitBeforeForwardReader>(
                          first_static_tag, &readiness, "below")
                      .addNextInbound<ArmsTheReaderBelowHandler>(
                          second_static_tag, &readiness)
                      .build();
  pipeline->context(second_static_tag)->awaitReadReady();

  // The handler above makes the handler below wait during the pass, and the
  // pass wakes it before the head.
  pipeline->onReadReady();

  EXPECT_THAT(readiness, ElementsAre("above", "below", "head"));
}

TEST(StaticPipelineTest, ReadReadyCallbackThatClosesPipelineSkipsHead) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<ClosesOnReadReadyReader>(first_static_tag)
                      .build();
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  // After close the head endpoint may be gone, so the pass must not call it.
  EXPECT_THAT(head.readReadyCount(), Eq(std::size_t{0}));
}

TEST(StaticPipelineTest, ReadReadyWakesHandlerBelowOneThatStaysArmed) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextInbound<AwaitBeforeForwardReader>(
                          first_static_tag, &readiness, "below")
                      .addNextInbound<StaysArmedReader>(
                          second_static_tag, &readiness, "above")
                      .build();

  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onReadReady();

  // The handler above stays armed, and the handler below and the head still
  // wake in the same pass.
  EXPECT_THAT(
      std::tuple(readiness, head.readReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"above", "below"}, std::size_t{1})));
}

template <typename>
using SegmentInboundAwaitingWriteReady = InboundAwaitingWriteReady;
template <typename>
using SegmentOutboundAwaitingReadReady = OutboundAwaitingReadReady;
template <typename>
using SegmentInboundResponder = InboundResponder;
template <typename>
using SegmentOutboundResponder = OutboundResponder;

// Calls use(builder, erased, segment) and returns its result. Every pipeline
// that builder() starts shares one EventBase, Head, Tail and allocator, which
// live until use returns.
//
// erased(args...) returns Handler, made from args, as an erased handler.
// segment(args...) returns SegmentHandler, made from args, inside a segment.
template <
    typename Handler,
    template <typename> class SegmentHandler,
    typename Head = StaticHeadHandler,
    typename Tail = StaticTailHandler,
    typename Use>
auto withStaticForms(Use use) {
  folly::EventBase eventBase;
  Head head;
  Tail tail;
  TestAllocator allocator;

  const auto builder = [&] {
    return StaticPipelineBuilder<Head, Tail, TestAllocator>(
               EvbExecutionDomain{eventBase})
        .setHead(&head)
        .setTail(&tail)
        .setAllocator(&allocator);
  };
  const auto erased = [](auto... args) {
    std::vector<detail::ErasedStaticHandler> erasedHandlers;
    erasedHandlers.push_back(
        detail::makeErasedStaticHandler<Handler>(
            first_erased_static_tag.id, args...));
    return erasedHandlers;
  };
  const auto segment = [](auto... args) {
    std::vector<detail::ErasedStaticSegment> segments;
    segments.push_back(
        StaticSegmentBuilder<>()
            .addHandler<SegmentHandler>(second_erased_static_tag.id, args...)
            .build());
    return segments;
  };

  return use(builder, erased, segment);
}

// Sends one read through Handler as a typed and an erased handler in one
// pipeline, and through SegmentHandler inside a segment in another. Returns
// each result and whether each pipeline then waits for write ready.
template <typename Handler, template <typename> class SegmentHandler>
std::tuple<Result, bool, Result, bool> readThroughStaticForms() {
  return withStaticForms<Handler, SegmentHandler>(
      [](auto builder, auto erased, auto segment) {
        const auto typedAndErased =
            builder()
                .template addNextInbound<Handler>(first_static_tag)
                .addStaticHandlers(erased())
                .build();
        const auto segmented = builder().addStaticSegments(segment()).build();

        // Braced initialization evaluates the calls from left to right.
        return std::tuple{
            typedAndErased->fireRead(TypeErasedBox{1}),
            typedAndErased->hasPendingWriteReady(),
            segmented->fireRead(TypeErasedBox{1}),
            segmented->hasPendingWriteReady()};
      });
}

// The same as readThroughStaticForms() for the write side: sends one write and
// returns whether each pipeline then waits for read ready.
template <typename Handler, template <typename> class SegmentHandler>
std::tuple<Result, bool, Result, bool> writeThroughStaticForms() {
  return withStaticForms<Handler, SegmentHandler>(
      [](auto builder, auto erased, auto segment) {
        const auto typedAndErased =
            builder()
                .template addNextOutbound<Handler>(first_static_tag)
                .addStaticHandlers(erased())
                .build();
        const auto segmented = builder().addStaticSegments(segment()).build();

        // Braced initialization evaluates the calls from left to right.
        return std::tuple{
            typedAndErased->fireWrite(erase_and_box(folly::IOBuf::create(0))),
            typedAndErased->hasPendingReadReady(),
            segmented->fireWrite(erase_and_box(folly::IOBuf::create(0))),
            segmented->hasPendingReadReady()};
      });
}

// A handler without onWriteReady() cannot wait for it, as a typed handler, as
// an erased one or inside a segment.
TEST(StaticPipelineTest, HandlerWithoutWriteReadyCallbackCannotAwaitIt) {
  EXPECT_THAT(
      (readThroughStaticForms<
          InboundAwaitingWriteReady,
          SegmentInboundAwaitingWriteReady>()),
      Eq(std::tuple{Result::Success, false, Result::Success, false}));
}

// A handler without onReadReady() cannot wait for it, as a typed handler, as
// an erased one or inside a segment.
TEST(StaticPipelineTest, HandlerWithoutReadReadyCallbackCannotAwaitIt) {
  EXPECT_THAT(
      (writeThroughStaticForms<
          OutboundAwaitingReadReady,
          SegmentOutboundAwaitingReadReady>()),
      Eq(std::tuple{Result::Success, false, Result::Success, false}));
}

// A head endpoint that takes every write and answers Backpressure.
class BackpressureStaticHead : public StaticHeadHandler {
 public:
  template <typename Context>
  Result onWrite(Context&, TypeErasedBox&&) noexcept {
    return Result::Backpressure;
  }
};

// A tail endpoint that takes every read and answers Backpressure.
class BackpressureStaticTail : public StaticTailHandler {
 public:
  template <typename Context>
  Result onRead(Context&, TypeErasedBox&&) noexcept {
    return Result::Backpressure;
  }
};

// Builds three pipelines: one with the typed handler that addTyped adds, one
// with Handler as an erased handler, and one with SegmentHandler inside a
// segment. Calls send and then wake on each pipeline, and returns the events
// that each handler records.
template <
    typename Head,
    typename Tail,
    typename Handler,
    template <typename> class SegmentHandler,
    typename AddTyped,
    typename Send,
    typename Wake>
std::array<std::vector<std::string>, 3> sendAndWakeInStaticForms(
    AddTyped addTyped, Send send, Wake wake) {
  return withStaticForms<Handler, SegmentHandler, Head, Tail>(
      [&](auto builder, auto erased, auto segment) {
        const auto sendAndWake = [&](auto pipeline) {
          send(*pipeline);
          wake(*pipeline);
        };
        std::array<std::vector<std::string>, 3> events;

        sendAndWake(addTyped(builder(), &events[0]).build());
        sendAndWake(builder().addStaticHandlers(erased(&events[1])).build());
        sendAndWake(builder().addStaticSegments(segment(&events[2])).build());
        return events;
      });
}

// The head endpoint takes the write and answers Backpressure, so the handler
// waits. The write-ready pass that the transport starts when it frees wakes it.
// This holds for a typed handler, an erased one and one inside a segment.
TEST(StaticPipelineTest, InboundOnlyHandlerWaitsForWriteReady) {
  const std::vector<std::string> waitAndWake{
      "write backpressure", "write ready"};

  EXPECT_THAT(
      (sendAndWakeInStaticForms<
          BackpressureStaticHead,
          StaticTailHandler,
          InboundResponder,
          SegmentInboundResponder>(
          [](auto builder, std::vector<std::string>* events) {
            return std::move(builder).template addNextInbound<InboundResponder>(
                first_static_tag, events);
          },
          [](auto& pipeline) {
            EXPECT_THAT(
                pipeline.fireRead(TypeErasedBox{1}), Eq(Result::Success));
          },
          [](auto& pipeline) { pipeline.onWriteReady(); })),
      ElementsAre(waitAndWake, waitAndWake, waitAndWake));
}

// The tail endpoint takes the read and answers Backpressure, so the handler
// waits until a read-ready pass. This holds for a typed handler, an erased one
// and one inside a segment.
TEST(StaticPipelineTest, OutboundOnlyHandlerWaitsForReadReady) {
  const std::vector<std::string> waitAndWake{"read backpressure", "read ready"};

  EXPECT_THAT(
      (sendAndWakeInStaticForms<
          StaticHeadHandler,
          BackpressureStaticTail,
          OutboundResponder,
          SegmentOutboundResponder>(
          [](auto builder, std::vector<std::string>* events) {
            return std::move(builder)
                .template addNextOutbound<OutboundResponder>(
                    first_static_tag, events);
          },
          [](auto& pipeline) {
            EXPECT_THAT(
                pipeline.fireWrite(erase_and_box(folly::IOBuf::create(0))),
                Eq(Result::Success));
          },
          [](auto& pipeline) { pipeline.onReadReady(); })),
      ElementsAre(waitAndWake, waitAndWake, waitAndWake));
}

// A head that waits on every write but has no onWriteReady().
class ArmingHeadWithoutWriteReady : public StaticHeadHandler {
 public:
  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&&) noexcept {
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
};

TEST(StaticPipelineTest, HeadWithoutWriteReadyCallbackCannotAwaitIt) {
  folly::EventBase eventBase;
  ArmingHeadWithoutWriteReady head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      ArmingHeadWithoutWriteReady,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain{eventBase})
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(pipeline->hasPendingWriteReady(), tail.writeReadyCount()),
      Eq(std::tuple(false, std::size_t{1})));
}

template <typename>
using SegmentWriter = AwaitBeforeForwardHandler;

// A segment handler waits at its place in the pipeline, after the typed
// handlers and the segments before it.
TEST(StaticPipelineTest, WriteReadyWakesSegmentHandlersFromHeadToTail) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentWriter>(
              first_erased_static_tag.id, &readiness, "segment1-a")
          .addHandler<SegmentWriter>(
              second_erased_static_tag.id, &readiness, "segment1-b")
          .build());
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentWriter>(
              third_erased_static_tag.id, &readiness, "segment2")
          .build());

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          first_static_tag, &readiness, "first")
                      .addStaticSegments(std::move(segments))
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "last")
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  EXPECT_THAT(
      readiness,
      ElementsAre("first", "segment1-a", "segment1-b", "segment2", "last"));
}

template <typename>
using SegmentReader = AwaitBeforeForwardReader;

// Inside a static segment, an outbound handler can wait for write ready, and an
// inbound handler can wait for read ready.
TEST(StaticPipelineTest, SegmentHandlersAwaitReady) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<detail::ErasedStaticSegment> segments;
  segments.push_back(
      StaticSegmentBuilder<>()
          .addHandler<SegmentWriter>(
              first_erased_static_tag.id, &readiness, "writer")
          .addHandler<SegmentReader>(
              second_erased_static_tag.id, &readiness, "reader")
          .build());
  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain{eventBase})
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addStaticSegments(std::move(segments))
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  EXPECT_THAT(pipeline->fireRead(TypeErasedBox{1}), Eq(Result::Success));
  pipeline->onWriteReady();
  pipeline->onReadReady();

  EXPECT_THAT(readiness, ElementsAre("writer", "reader"));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
