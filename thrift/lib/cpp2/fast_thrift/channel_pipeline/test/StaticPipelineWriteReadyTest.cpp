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

#include <cstddef>
#include <deque>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

using namespace testing;

// A tail handler that records "tail" when it gets write-ready, so that a test
// can see when the pass notifies the tail.
class WriteReadyRecordingStaticTail : public StaticTailHandler {
 public:
  explicit WriteReadyRecordingStaticTail(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  void onWriteReady() noexcept { readiness_->emplace_back("tail"); }

 private:
  std::vector<std::string>* readiness_;
};

enum class WriteReadyRegistration { Arm, Cancel };

class WriteReadyRegisteringStaticTail : public WriteReadyRecordingStaticTail {
 public:
  using WriteReadyRecordingStaticTail::WriteReadyRecordingStaticTail;

  Result onRead(auto& ctx, TypeErasedBox&& message) noexcept {
    EXPECT_FALSE(ctx.isAwaitingWriteReady());
    if (message.get<WriteReadyRegistration>() == WriteReadyRegistration::Arm) {
      ctx.awaitWriteReady();
    } else {
      ctx.cancelAwaitWriteReady();
    }
    EXPECT_FALSE(ctx.isAwaitingWriteReady());
    return Result::Success;
  }
};

HANDLER_TAG(await_before_forward_static);

// Head whose every write leaves it blocked until its next onWriteReady(). With
// staysBlocked set, it stays blocked through that call and becomes ready in
// the call after it.
class BlockingStaticHead {
 public:
  explicit BlockingStaticHead(std::vector<std::string>* readiness)
      : readiness_(readiness) {}

  template <typename Context>
  Result onWrite(Context& ctx, TypeErasedBox&&) noexcept {
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->emplace_back("head");
    if (!std::exchange(staysBlocked, false)) {
      ctx.cancelAwaitWriteReady();
    }
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  bool staysBlocked{false};

 private:
  std::vector<std::string>* readiness_;
};

// Holds every write and answers Backpressure until its first onWriteReady(),
// which forwards what it holds.
class BlockedUntilReadyHandler {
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    if (!blocked_) {
      return ctx.fireWrite(std::move(msg));
    }
    held_.push_back(std::move(msg));
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    blocked_ = false;
    ctx.cancelAwaitWriteReady();
    for (TypeErasedBox& msg : held_) {
      (void)ctx.fireWrite(std::move(msg));
    }
    held_.clear();
  }

 private:
  bool blocked_{true};
  std::vector<TypeErasedBox> held_;
};

// Waits for write-ready before it forwards a write. When it wakes, it writes
// one more message and records the result of that write.
class WriteOnReadyHandler {
 public:
  explicit WriteOnReadyHandler(std::vector<Result>* results)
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.cancelAwaitWriteReady();
    const Result result = ctx.fireWrite(erase_and_box(folly::IOBuf::create(0)));
    results_->push_back(result);
    if (result == Result::Backpressure) {
      ctx.awaitWriteReady();
    }
  }

 private:
  std::vector<Result>* results_;
};

// Waits for write-ready before it forwards a write, and stays armed when it
// wakes, as a handler that is still blocked does. It records its name when it
// wakes.
class StaysArmedHandler {
 public:
  StaysArmedHandler(std::vector<std::string>* readiness, std::string name)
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context&) noexcept {
    readiness_->push_back(name_);
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Waits for write-ready before it forwards a write. When it wakes, it asks for
// one more write-ready pass and cancels. It records its name when it wakes.
class NestedWriteReadyHandler {
 public:
  NestedWriteReadyHandler(std::vector<std::string>* readiness, std::string name)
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->push_back(name_);
    ctx.pipeline()->onWriteReady();
    ctx.cancelAwaitWriteReady();
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
};

// Waits for write-ready before it forwards a write. It stays armed when it
// first wakes and cancels when it wakes again. It records its name each time.
class ArmedForOnePassHandler {
 public:
  ArmedForOnePassHandler(std::vector<std::string>* readiness, std::string name)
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->push_back(name_);
    if (std::exchange(wokenBefore_, true)) {
      ctx.cancelAwaitWriteReady();
    }
  }

 private:
  std::vector<std::string>* readiness_;
  std::string name_;
  bool wokenBefore_{false};
};

// Waits for write-ready before it forwards a write. When it wakes, it cancels
// and arms again, as a handler that is still blocked after its callback does.
// It counts its wakes, and after 3 it stops arming again, so that a pass that
// wakes it again cannot loop forever.
class ArmsAgainWhenWokenHandler {
 public:
  explicit ArmsAgainWhenWokenHandler(std::size_t* wakes) : wakes_(wakes) {}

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
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.cancelAwaitWriteReady();
    if (++*wakes_ < 3) {
      ctx.awaitWriteReady();
    }
  }

 private:
  std::size_t* wakes_;
};

// When it wakes, it stops waiting and makes the handler with
// second_static_tag wait for write-ready. It records its name when it wakes.
class ArmsTheHandlerAboveHandler {
 public:
  explicit ArmsTheHandlerAboveHandler(std::vector<std::string>* readiness)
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    readiness_->emplace_back("below");
    ctx.cancelAwaitWriteReady();
    ctx.pipeline()->context(second_static_tag)->awaitWriteReady();
  }

 private:
  std::vector<std::string>* readiness_;
};

// Queues every write and waits for write-ready. When it wakes, it writes the
// queued messages until a write returns Backpressure, and records each result.
class QueuedWriterHandler {
 public:
  explicit QueuedWriterHandler(std::vector<Result>* results)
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    queued_.push_back(std::move(msg));
    ctx.awaitWriteReady();
    return Result::Backpressure;
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.cancelAwaitWriteReady();
    while (!queued_.empty()) {
      const Result result = ctx.fireWrite(std::move(queued_.front()));
      queued_.pop_front();
      results_->push_back(result);
      if (result == Result::Backpressure) {
        ctx.awaitWriteReady();
        break;
      }
    }
  }

 private:
  std::vector<Result>* results_;
  std::deque<TypeErasedBox> queued_;
};

// Waits for write-ready before it forwards a write, and closes the pipeline
// when it wakes.
class ClosesOnWriteReadyHandler {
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.pipeline()->close();
  }
};

// Waits for write-ready before it forwards a write. When it wakes, it cancels,
// asks for one more write-ready pass and writes one more message.
class NestedWriteReadyThenWriteHandler {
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
  Result onWrite(Context& ctx, TypeErasedBox&& msg) noexcept {
    ctx.awaitWriteReady();
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    ctx.cancelAwaitWriteReady();
    ctx.pipeline()->onWriteReady();
    (void)ctx.fireWrite(erase_and_box(folly::IOBuf::create(0)));
  }
};

TEST(StaticPipelineTest, TailCannotArmOrCancelHeadWriteReadiness) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  WriteReadyRegisteringStaticTail tail(&readiness);
  TestAllocator allocator;
  auto pipeline = StaticPipelineBuilder<
                      BlockingStaticHead,
                      WriteReadyRegisteringStaticTail,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .build();

  EXPECT_EQ(
      pipeline->fireRead(TypeErasedBox{WriteReadyRegistration::Arm}),
      Result::Success);
  EXPECT_FALSE(pipeline->isHeadWriteBackpressured());

  EXPECT_EQ(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Result::Backpressure);
  ASSERT_TRUE(pipeline->isHeadWriteBackpressured());
  EXPECT_EQ(
      pipeline->fireRead(TypeErasedBox{WriteReadyRegistration::Cancel}),
      Result::Success);
  EXPECT_TRUE(pipeline->isHeadWriteBackpressured());
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("head", "tail"));
  EXPECT_FALSE(pipeline->isHeadWriteBackpressured());
}

TEST(StaticPipelineTest, HeadReceivesWriteReadyBeforeHandlers) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      BlockingStaticHead,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          await_before_forward_static_tag, &readiness)
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("head", "handler"));
}

TEST(StaticPipelineTest, HandlersWaitWhileHeadStaysBlocked) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  head.staysBlocked = true;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      BlockingStaticHead,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          await_before_forward_static_tag, &readiness)
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("head", "head", "handler"));
}

TEST(StaticPipelineTest, WriteReadyWakesHandlersFromHeadToTail) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<detail::ErasedStaticHandler> erasedHandlers;
  erasedHandlers.push_back(
      detail::makeErasedStaticHandler<AwaitBeforeForwardHandler>(
          first_erased_static_tag.id, &readiness, "erased"));

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      StaticTailHandler,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          first_static_tag, &readiness, "first")
                      .addStaticHandlers(std::move(erasedHandlers))
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "last")
                      .build();

  // The write reaches the handlers from the tail toward the head, so they arm
  // in the order last, erased, first.
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("first", "erased", "last"));
}

TEST(StaticPipelineTest, FreedHandlerLetsHandlerAboveWriteInSamePass) {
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
          .addNextOutbound<BlockedUntilReadyHandler>(first_static_tag)
          .addNextOutbound<WriteOnReadyHandler>(second_static_tag, &results)
          .build();

  // The writer above arms before the blocked handler does.
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(results, head.writeCount(), pipeline->hasPendingWriteReady()),
      Eq(std::tuple(std::vector{Result::Success}, std::size_t{2}, false)));
}

TEST(StaticPipelineTest, HandlerArmedBehindThePassWakesInTheNextPass) {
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
          .addNextOutbound<BlockedUntilReadyHandler>(first_static_tag)
          .addNextOutbound<QueuedWriterHandler>(second_static_tag, &results)
          .build();
  // The writer above queues two messages. The handler below does not wait
  // when the pass starts.
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));

  // The writer wakes and writes into the handler below, which holds the
  // message and starts to wait behind the pass. The pass does not wake it
  // again and notifies the tail.
  pipeline->onWriteReady();
  const auto afterPass = std::tuple(
      results,
      head.writeCount(),
      pipeline->hasPendingWriteReady(),
      tail.writeReadyCount());
  // The next pass wakes the handler below and then the writer.
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(
          afterPass,
          results,
          head.writeCount(),
          pipeline->hasPendingWriteReady(),
          tail.writeReadyCount()),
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

TEST(StaticPipelineTest, HandlerThatArmsAgainInItsCallbackWakesOncePerPass) {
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
          .addNextOutbound<ArmsAgainWhenWokenHandler>(first_static_tag, &wakes)
          .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  EXPECT_THAT(
      std::tuple(
          wakes, tail.writeReadyCount(), pipeline->hasPendingWriteReady()),
      Eq(std::tuple(std::size_t{1}, std::size_t{1}, true)));
}

TEST(StaticPipelineTest, HandlerArmedAboveThePassWakesInIt) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  StaticHeadHandler head;
  WriteReadyRecordingStaticTail tail(&readiness);
  TestAllocator allocator;

  auto pipeline = StaticPipelineBuilder<
                      StaticHeadHandler,
                      WriteReadyRecordingStaticTail,
                      TestAllocator>(EvbExecutionDomain(eventBase))
                      .setHead(&head)
                      .setTail(&tail)
                      .setAllocator(&allocator)
                      .addNextOutbound<ArmsTheHandlerAboveHandler>(
                          first_static_tag, &readiness)
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "above")
                      .build();
  pipeline->context(first_static_tag)->awaitWriteReady();

  // The handler below makes the handler above wait during the pass, and the
  // pass wakes it before the tail.
  pipeline->onWriteReady();

  EXPECT_THAT(readiness, ElementsAre("below", "above", "tail"));
}

TEST(StaticPipelineTest, WriteReadyWakesHandlerAboveOneThatStaysArmed) {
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
                      .addNextOutbound<StaysArmedHandler>(
                          first_static_tag, &readiness, "below")
                      .addNextOutbound<AwaitBeforeForwardHandler>(
                          second_static_tag, &readiness, "above")
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  // The handler below stays armed, and the handler above and the tail still
  // wake in the same pass.
  EXPECT_THAT(
      std::tuple(readiness, tail.writeReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"below", "above"}, std::size_t{1})));
}

TEST(StaticPipelineTest, NestedWriteReadyWakesAHandlerThatStaysArmedAgain) {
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
                      .addNextOutbound<NestedWriteReadyHandler>(
                          first_static_tag, &readiness, "nested")
                      .addNextOutbound<ArmedForOnePassHandler>(
                          second_static_tag, &readiness, "armed")
                      .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  // The nested request runs as a second pass after the first one. The handler
  // that stays armed through the first pass wakes again in the second, and the
  // tail hears of each pass.
  EXPECT_THAT(
      std::tuple(readiness, tail.writeReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"nested", "armed", "armed"},
          std::size_t{2})));
}

TEST(StaticPipelineTest, PassStopsWhenAHandlerMakesTheHeadWaitAgain) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;
  std::vector<Result> results;

  auto pipeline =
      StaticPipelineBuilder<
          BlockingStaticHead,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<WriteOnReadyHandler>(first_static_tag, &results)
          .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  // The handler's write from its callback makes the head wait again, so the
  // pass ends before the tail.
  EXPECT_THAT(
      std::tuple(readiness, results, tail.writeReadyCount()),
      Eq(std::tuple(
          std::vector<std::string>{"head"},
          std::vector{Result::Backpressure},
          std::size_t{0})));
}

TEST(StaticPipelineTest, WriteReadyRequestedDuringAPassThatStopsIsDropped) {
  folly::EventBase eventBase;
  std::vector<std::string> readiness;
  BlockingStaticHead head(&readiness);
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline =
      StaticPipelineBuilder<
          BlockingStaticHead,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<NestedWriteReadyThenWriteHandler>(first_static_tag)
          .build();

  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Backpressure));
  pipeline->onWriteReady();

  // The handler's write makes the head wait again, which stops the pass. The
  // pass that the handler asked for is dropped, so the head keeps waiting for
  // the next transport call and the tail hears nothing.
  EXPECT_THAT(
      std::tuple(
          readiness, tail.writeReadyCount(), pipeline->hasPendingWriteReady()),
      Eq(std::tuple(std::vector<std::string>{"head"}, std::size_t{0}, true)));
}

TEST(StaticPipelineTest, WriteReadyCallbackThatClosesPipelineSkipsTail) {
  folly::EventBase eventBase;
  StaticHeadHandler head;
  StaticTailHandler tail;
  TestAllocator allocator;

  auto pipeline =
      StaticPipelineBuilder<
          StaticHeadHandler,
          StaticTailHandler,
          TestAllocator>(EvbExecutionDomain(eventBase))
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextOutbound<ClosesOnWriteReadyHandler>(first_static_tag)
          .build();
  EXPECT_THAT(
      pipeline->fireWrite(erase_and_box(folly::IOBuf::create(0))),
      Eq(Result::Success));
  pipeline->onWriteReady();

  // After close the tail endpoint may be gone, so the pass must not call it.
  EXPECT_THAT(tail.writeReadyCount(), Eq(std::size_t{0}));
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
