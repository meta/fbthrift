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

#include <unistd.h>
#include <gtest/gtest.h>

#include <atomic>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>

#include <folly/ScopeGuard.h>

#include <folly/executors/ManualExecutor.h>
#include <folly/io/async/DelayedDestruction.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/Request.h>
#include <folly/io/async/ScopedEventBaseThread.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/FastHandlerCallback.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/FastHandlerCoro.h>

namespace apache::thrift::fast_thrift::thrift {

namespace {

HANDLER_TAG(completion_capture_handler);

template <typename Function>
void runOnEventBaseForTest(folly::EventBase& evb, Function&& function) {
  if (evb.inRunningEventBaseThread()) {
    static_cast<Function&&>(function)();
    return;
  }
  bool ran = false;
  evb.runInEventBaseThreadAlwaysEnqueue([&] {
    static_cast<Function&&>(function)();
    ran = true;
  });
  while (!ran) {
    evb.loopOnce(EVLOOP_NONBLOCK);
  }
}

struct RecorderDestruction {
  int count{0};
  int resultCount{0};
  int doneCount{0};
  int exceptionCount{0};
};

// Records the invocations made by the FastHandlerCallback's static
// function-pointer dispatch. Subclasses ThriftServerAppAdapter so the
// callback's adapterGuard_ (a DestructorGuard) operates on a real
// DelayedDestruction; the static dispatch fns downcast to read counters.
class RecordingAdapter : public ThriftServerAppAdapter {
 public:
  explicit RecordingAdapter(
      bool* destroyed = nullptr, RecorderDestruction* destruction = nullptr)
      : destroyed_(destroyed), destruction_(destruction) {}

  int resultCount{0};
  int doneCount{0};
  int exceptionCount{0};
  uint32_t lastStreamId{0};
  int lastValue{0};
  std::string lastExceptionMessage;
  FastHandlerCallback<int>* reentrantCallback{nullptr};
  // Recorded rather than kept alive: the thunks own the context and drop it,
  // so only its identity survives the call.
  const ThriftRequestContext* lastRequestContext{nullptr};
  folly::RequestContext* lastFollyRequestContext{nullptr};
  void releaseRequestOnEventBase(
      ThriftRequestContextPtr requestContext,
      folly::DelayedDestruction::DestructorGuard&& adapterGuard) noexcept {
    auto* evb = getEventBase();
    if (evb->inRunningEventBaseThread()) {
      return;
    }
    evb->runInEventBaseThreadAlwaysEnqueue(
        [adapterGuard = std::move(adapterGuard),
         requestContext = std::move(requestContext)]() mutable {
          std::optional<server::RequestContextScopeGuard> scope;
          if (requestContext != nullptr) {
            scope.emplace(requestContext.get());
          }
          requestContext.reset();
        });
  }

  void markPipelineClosed() {
    pipelineActive_ = false;
    pipeline_.reset();
    pipelineGuard_.reset();
  }

 protected:
  ~RecordingAdapter() override {
    if (destruction_) {
      ++destruction_->count;
      destruction_->resultCount = resultCount;
      destruction_->doneCount = doneCount;
      destruction_->exceptionCount = exceptionCount;
    }
    if (destroyed_) {
      *destroyed_ = true;
    }
  }

 private:
  bool* destroyed_;
  RecorderDestruction* destruction_;
};

RecordingAdapter& asRecorder(ThriftServerAppAdapter* p) {
  return *static_cast<RecordingAdapter*>(p);
}

// Impersonates the codegen result thunk: records the invocation instead of
// building/writing a response. The real thunk rides the requestContext onto
// the message; the fake just records which one it was handed.
void onResult(
    ThriftServerAppAdapter* a,
    uint32_t streamId,
    ThriftRequestContextPtr requestContext,
    folly::DelayedDestruction::DestructorGuard&& adapterGuard,
    int&& value) noexcept {
  auto& r = asRecorder(a);
  r.resultCount++;
  r.lastStreamId = streamId;
  r.lastValue = value;
  r.lastRequestContext = requestContext.get();
  r.lastFollyRequestContext = folly::RequestContext::try_get();
  if (auto* callback = std::exchange(r.reentrantCallback, nullptr)) {
    callback->result(456);
  }
  r.releaseRequestOnEventBase(
      std::move(requestContext), std::move(adapterGuard));
}

// The by-value exception_wrapper matches the ExceptionFn signature.
void onException(
    ThriftServerAppAdapter* a,
    uint32_t streamId,
    ThriftRequestContextPtr requestContext,
    folly::DelayedDestruction::DestructorGuard&& adapterGuard,
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    folly::exception_wrapper ew,
    bool) noexcept {
  auto& r = asRecorder(a);
  r.exceptionCount++;
  r.lastStreamId = streamId;
  r.lastExceptionMessage = ew.what().toStdString();
  r.lastRequestContext = requestContext.get();
  r.lastFollyRequestContext = folly::RequestContext::try_get();
  r.releaseRequestOnEventBase(
      std::move(requestContext), std::move(adapterGuard));
}

struct ThrowingMoveValue {
  explicit ThrowingMoveValue(int value, int* moveCount = nullptr)
      : value(value), moveCount(moveCount) {}

  ThrowingMoveValue(const ThrowingMoveValue&) = delete;
  ThrowingMoveValue& operator=(const ThrowingMoveValue&) = delete;
  ThrowingMoveValue(ThrowingMoveValue&& other) noexcept(false)
      : value(std::exchange(other.value, 0)), moveCount(other.moveCount) {
    if (moveCount != nullptr) {
      ++*moveCount;
    }
  }
  ThrowingMoveValue& operator=(ThrowingMoveValue&&) = delete;

  int value;
  int* moveCount;
};

void onThrowingMoveResult(
    ThriftServerAppAdapter* a,
    uint32_t streamId,
    ThriftRequestContextPtr requestContext,
    folly::DelayedDestruction::DestructorGuard&& adapterGuard,
    ThrowingMoveValue&& value) noexcept {
  auto& r = asRecorder(a);
  r.resultCount++;
  r.lastStreamId = streamId;
  r.lastValue = value.value;
  r.lastRequestContext = requestContext.get();
  r.lastFollyRequestContext = folly::RequestContext::try_get();
  r.releaseRequestOnEventBase(
      std::move(requestContext), std::move(adapterGuard));
}

void onDone(
    ThriftServerAppAdapter* a,
    uint32_t streamId,
    ThriftRequestContextPtr requestContext,
    folly::DelayedDestruction::DestructorGuard&& adapterGuard) noexcept {
  auto& r = asRecorder(a);
  r.doneCount++;
  r.lastStreamId = streamId;
  r.lastRequestContext = requestContext.get();
  r.lastFollyRequestContext = folly::RequestContext::try_get();
  r.releaseRequestOnEventBase(
      std::move(requestContext), std::move(adapterGuard));
}

void configureClosedPipeline(folly::EventBase& evb, RecordingAdapter& adapter) {
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(&adapter)
                      .setAllocator(&allocator)
                      .build();
  adapter.setPipeline(pipeline.get());
  adapter.markPipelineClosed();
}

struct RecordingAdapterDeleter {
  folly::EventBase* evb{nullptr};

  void operator()(RecordingAdapter* adapter) const noexcept {
    runOnEventBaseForTest(*evb, [adapter] { adapter->destroy(); });
  }
};

using RecordingAdapterPtr =
    std::unique_ptr<RecordingAdapter, RecordingAdapterDeleter>;

RecordingAdapterPtr makeRecorder(
    folly::EventBase& evb,
    bool* destroyed = nullptr,
    RecorderDestruction* destruction = nullptr) {
  RecordingAdapterPtr adapter(
      new RecordingAdapter(destroyed, destruction),
      RecordingAdapterDeleter{&evb});
  configureClosedPipeline(evb, *adapter);
  return adapter;
}

template <
    typename Callback,
    typename ResultFn,
    typename ExceptionFn,
    typename Context>
detail::CallbackPtr<Callback> makeCallbackOnEventBase(
    ResultFn resultFn,
    ExceptionFn exceptionFn,
    ThriftServerAppAdapter* handler,
    uint32_t streamId,
    folly::EventBase& evb,
    folly::Executor* executor,
    Context&& requestContext) {
  detail::CallbackPtr<Callback> callback;
  runOnEventBaseForTest(evb, [&] {
    callback = makeFastHandlerCallback<Callback>(
        resultFn,
        exceptionFn,
        handler,
        streamId,
        evb,
        executor,
        static_cast<Context&&>(requestContext));
  });
  return callback;
}

struct CallbackCleanupExtension {
  EXTENSION_ID(fast_handler_callback_cleanup);

  struct RequestState {
    RequestState(int* destroyed, folly::RequestContext* requestContext)
        : destroyed(destroyed), requestContext(requestContext) {}

    ~RequestState() {
      ++*destroyed;
      EXPECT_EQ(folly::RequestContext::try_get(), requestContext);
    }

    int* destroyed;
    folly::RequestContext* requestContext;
  };
};

constexpr uint32_t kStreamId = 42;

class RejectingExecutor final : public folly::Executor {
 public:
  [[noreturn]] void add(folly::Func) override {
    throw std::runtime_error("rejected");
  }
};

class EnqueueThenThrowExecutor final : public folly::Executor {
 public:
  void add(folly::Func func) override {
    EXPECT_FALSE(task_.has_value());
    task_.emplace(std::move(func));
    throw std::runtime_error("rejected after enqueue");
  }

  void runStoredTask() {
    ASSERT_TRUE(task_.has_value());
    auto task = std::move(*task_);
    task_.reset();
    task();
  }

 private:
  std::optional<folly::Func> task_;
};

class DroppingExecutor final : public folly::Executor {
 public:
  void add(folly::Func) override {}
};

class CompletionCaptureHandler {
 public:
  using SubscribedEvents =
      channel_pipeline::Events<ThriftServerRequestCompletedEvent>;

  template <typename Context>
  channel_pipeline::Result onRead(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    return ctx.fireRead(std::move(msg));
  }
  template <typename Context>
  channel_pipeline::Result onWrite(
      Context& ctx, channel_pipeline::TypeErasedBox&& msg) noexcept {
    return ctx.fireWrite(std::move(msg));
  }
  template <typename Context>
  void onException(Context& ctx, folly::exception_wrapper&& e) noexcept {
    ctx.fireException(std::move(e));
  }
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
  void onWriteReady(Context&) noexcept {}

  template <channel_pipeline::PipelineEvent E, typename Context>
    requires std::same_as<E, ThriftServerRequestCompletedEvent>
  void on(Context&, const ThriftServerRequestCompletedEvent& event) noexcept {
    ++count;
    streamId = event.streamId;
  }

  int count{0};
  uint32_t streamId{0};
};

template <typename F>
void runOnHandlerExecutorForTest(
    folly::Executor* executor, folly::EventBase& evb, F&& fn) {
  using Task = detail::HandlerExecutorTask<std::decay_t<F>>;
  Task task(channel_pipeline::EvbExecutionDomain{evb}, static_cast<F&&>(fn));
  detail::runOnHandlerExecutor(executor, std::move(task));
}

folly::coro::movable_task<int> observeCancellationToken(
    bool& observedCancellation) {
  const auto& token = co_await folly::coro::co_current_cancellation_token;
  observedCancellation = token.isCancellationRequested();
  co_return 123;
}

} // namespace

TEST(FastHandlerCallbackTest, RejectedExecutorRunsTaskInline) {
  folly::EventBase evb;
  RejectingExecutor executor;
  int calls = 0;

  runOnEventBaseForTest(evb, [&] {
    runOnHandlerExecutorForTest(&executor, evb, [&]() noexcept { ++calls; });
    EXPECT_EQ(calls, 1);
  });

  EXPECT_EQ(calls, 1);
}

TEST(FastHandlerCallbackTest, ThrowAfterEnqueueRunsTaskExactlyOnce) {
  folly::EventBase evb;
  EnqueueThenThrowExecutor executor;
  int calls = 0;

  runOnHandlerExecutorForTest(&executor, evb, [&]() noexcept { ++calls; });
  EXPECT_EQ(calls, 0);

  executor.runStoredTask();
  EXPECT_EQ(calls, 1);
}

TEST(FastHandlerCallbackTest, DroppedExecutorTaskFallsBackToEventBase) {
  folly::EventBase evb;
  DroppingExecutor executor;
  int calls = 0;

  runOnHandlerExecutorForTest(&executor, evb, [&]() noexcept { ++calls; });
  EXPECT_EQ(calls, 0);
  runOnEventBaseForTest(evb, [] {});

  EXPECT_EQ(calls, 1);
}

TEST(FastHandlerCallbackTest, DroppedDispatchTaskCompletesWithError) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  DroppingExecutor executor;
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  auto requestContext = makeThriftRequestContext(evb);
  auto* const requestFollyContext =
      requestContext->getFollyRequestContext().get();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      &executor,
      std::move(requestContext));

  executor.add([cb = std::move(cb)]() mutable {
    cb->markHandlerStarted();
    cb->result(123);
  });

  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});

  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastFollyRequestContext, requestFollyContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
  EXPECT_NE(
      rec->lastExceptionMessage.find(detail::kHandlerExecutorUnavailable),
      std::string::npos);
}

TEST(FastHandlerCallbackTest, ResultInvokesResultFnAndSuppressesDestructor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    cb->result(123);
  }
  EXPECT_EQ(rec->resultCount, 0);
  runOnEventBaseForTest(evb, [] {});
  // Single success invocation, no synthetic destructor exception.
  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->exceptionCount, 0);
  EXPECT_EQ(rec->lastStreamId, kStreamId);
  EXPECT_EQ(rec->lastValue, 123);
}

TEST(FastHandlerCallbackTest, StorageBypassesEventBaseAllocator) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto& allocator = mem::EvbAllocator::getOrCreate(evb);
  const auto baseline = allocator.snapshotStats().outstandingAllocations;

  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    EXPECT_EQ(allocator.snapshotStats().outstandingAllocations, baseline);
    cb->result(123);
  }

  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(allocator.snapshotStats().outstandingAllocations, baseline);
}

TEST(FastHandlerCallbackTest, CancellationAcknowledgementCompletesOnce) {
  folly::EventBase evb;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto rec = makeRecorder(evb);
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(rec.get())
                      .setAllocator(&allocator)
                      .addNextDuplex<CompletionCaptureHandler>(
                          completion_capture_handler_tag)
                      .build();
  auto* capturePtr = &pipeline->handler(completion_capture_handler_tag);
  rec->setPipeline(pipeline.get());
  auto requestContext = makeThriftRequestContext(evb);
  requestContext->enableCancellation();
  requestContext->requestCancellation();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      nullptr,
      std::move(requestContext));

  cb->cancelled();
  cb->cancelled();
  cb->result(123);
  evb.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_EQ(capturePtr->count, 1);
  EXPECT_EQ(capturePtr->streamId, kStreamId);
  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(rec->exceptionCount, 0);

  cb.reset();
  runOnEventBaseForTest(evb, [&] {
    rec->resetPipeline();
    pipeline.reset();
  });
}

TEST(FastHandlerCallbackTest, CancellationAfterPipelineResetIsDropped) {
  folly::EventBase evb;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto rec = makeRecorder(evb);
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(rec.get())
                      .setAllocator(&allocator)
                      .build();
  rec->setPipeline(pipeline.get());
  auto requestContext = makeThriftRequestContext(evb);
  requestContext->enableCancellation();
  requestContext->requestCancellation();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      nullptr,
      std::move(requestContext));

  runOnEventBaseForTest(evb, [&] { rec->resetPipeline(); });
  cb->cancelled();
  evb.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [&] { pipeline.reset(); });
}

TEST(FastHandlerCallbackTest, CancellationCallbackCanAcknowledgeReentrantly) {
  folly::EventBase evb;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto rec = makeRecorder(evb);
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(rec.get())
                      .setAllocator(&allocator)
                      .addNextDuplex<CompletionCaptureHandler>(
                          completion_capture_handler_tag)
                      .build();
  auto* capturePtr = &pipeline->handler(completion_capture_handler_tag);
  rec->setPipeline(pipeline.get());
  auto requestContext = makeThriftRequestContext(evb);
  requestContext->enableCancellation();
  auto* requestContextPtr = requestContext.get();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      nullptr,
      std::move(requestContext));
  folly::CancellationCallback cancellationCallback(
      cb->getCancellationToken(), [&] { cb->cancelled(); });

  EXPECT_TRUE(requestContextPtr->requestCancellation());
  EXPECT_EQ(capturePtr->count, 0);
  evb.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_EQ(capturePtr->count, 1);
  EXPECT_EQ(capturePtr->streamId, kStreamId);
  cb.reset();
  runOnEventBaseForTest(evb, [&] {
    rec->resetPipeline();
    pipeline.reset();
  });
}

TEST(
    FastHandlerCallbackTest,
    CancellationRacingResultCompletesOnceWithOrWithoutExecutor) {
  folly::EventBase evb;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto rec = makeRecorder(evb);
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(rec.get())
                      .setAllocator(&allocator)
                      .addNextDuplex<CompletionCaptureHandler>(
                          completion_capture_handler_tag)
                      .build();
  auto* capturePtr = &pipeline->handler(completion_capture_handler_tag);
  rec->setPipeline(pipeline.get());

  constexpr int kIterationsPerMode = 100;
  for (const bool useExecutor : {false, true}) {
    for (int i = 0; i < kIterationsPerMode; ++i) {
      folly::ManualExecutor executor;
      auto* const executorPtr = useExecutor ? &executor : nullptr;
      auto requestContext = makeThriftRequestContext(evb);
      requestContext->enableCancellation();
      auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
          &onResult,
          &onException,
          rec.get(),
          kStreamId,
          evb,
          executorPtr,
          std::move(requestContext));
      cb->markHandlerStarted();

      std::atomic<bool> start{false};
      std::thread response([&] {
        std::optional<detail::HandlerExecutorScope> scope;
        if (executorPtr != nullptr) {
          scope.emplace(executorPtr);
        }
        while (!start.load(std::memory_order_acquire)) {
        }
        cb->result(123);
      });
      std::thread cancellation([&] {
        while (!start.load(std::memory_order_acquire)) {
        }
        cb->cancelled();
      });

      start.store(true, std::memory_order_release);
      response.join();
      cancellation.join();
      evb.loopOnce(EVLOOP_NONBLOCK);
      cb.reset();
    }
  }

  EXPECT_EQ(rec->resultCount + capturePtr->count, 2 * kIterationsPerMode);
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [&] {
    rec->resetPipeline();
    pipeline.reset();
  });
}

TEST(FastHandlerCallbackTest, CancellationRacingVoidCompletionCompletesOnce) {
  folly::EventBase evb;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto rec = makeRecorder(evb);
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(rec.get())
                      .setAllocator(&allocator)
                      .addNextDuplex<CompletionCaptureHandler>(
                          completion_capture_handler_tag)
                      .build();
  auto* capturePtr = &pipeline->handler(completion_capture_handler_tag);
  rec->setPipeline(pipeline.get());

  constexpr int kIterations = 100;
  for (int i = 0; i < kIterations; ++i) {
    auto requestContext = makeThriftRequestContext(evb);
    requestContext->enableCancellation();
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
        &onDone,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        nullptr,
        std::move(requestContext));

    std::atomic<bool> start{false};
    std::thread response([&] {
      while (!start.load(std::memory_order_acquire)) {
      }
      cb->done();
    });
    std::thread cancellation([&] {
      while (!start.load(std::memory_order_acquire)) {
      }
      cb->cancelled();
    });

    start.store(true, std::memory_order_release);
    response.join();
    cancellation.join();
    evb.loopOnce(EVLOOP_NONBLOCK);
    cb.reset();
  }

  EXPECT_EQ(rec->doneCount + capturePtr->count, kIterations);
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [&] {
    rec->resetPipeline();
    pipeline.reset();
  });
}

TEST(FastHandlerCallbackTest, CoroutineReceivesRequestCancellationToken) {
  folly::EventBase evb;
  channel_pipeline::test::StaticMockHeadHandler head;
  channel_pipeline::test::TestAllocator allocator;
  auto rec = makeRecorder(evb);
  auto pipeline = channel_pipeline::StaticPipelineBuilder<
                      channel_pipeline::test::StaticMockHeadHandler,
                      RecordingAdapter,
                      channel_pipeline::test::TestAllocator>(
                      channel_pipeline::EvbExecutionDomain{evb})
                      .setHead(&head)
                      .setTail(rec.get())
                      .setAllocator(&allocator)
                      .addNextDuplex<CompletionCaptureHandler>(
                          completion_capture_handler_tag)
                      .build();
  auto* capturePtr = &pipeline->handler(completion_capture_handler_tag);
  rec->setPipeline(pipeline.get());
  auto requestContext = makeThriftRequestContext(evb);
  requestContext->enableCancellation();
  requestContext->requestCancellation();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      nullptr,
      std::move(requestContext));
  bool observedCancellation = false;

  runOnEventBaseForTest(evb, [&] {
    detail::fastRunCoro(
        std::move(cb), observeCancellationToken(observedCancellation));
  });
  evb.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_TRUE(observedCancellation);
  EXPECT_EQ(capturePtr->count, 1);
  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [&] {
    rec->resetPipeline();
    pipeline.reset();
  });
}

TEST(FastHandlerCallbackTest, DuplicateCompletionIsIgnored) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);

  cb->result(123);
  cb->result(456);

  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastValue, 123);
}

TEST(FastHandlerCallbackTest, ReentrantCompletionIsIgnored) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
  rec->reentrantCallback = cb.get();

  cb->result(123);

  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastValue, 123);
}

TEST(FastHandlerCallbackTest, MarkHandlerStartedDoesNotRearmCompletion) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, rec.get(), kStreamId, evb, &executor, nullptr);

  {
    detail::HandlerExecutorScope scope(&executor);
    cb->result(123);
  }
  cb->markHandlerStarted();
  {
    detail::HandlerExecutorScope scope(&executor);
    cb->result(456);
  }

  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastValue, 123);
}

TEST(FastHandlerCallbackTest, ResultRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  auto requestContext = makeThriftRequestContext(evb);
  auto* const requestFollyContext =
      requestContext->getFollyRequestContext().get();
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        &executor,
        std::move(requestContext));
    cb->result(123);
  }

  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastValue, 123);
  EXPECT_EQ(rec->lastFollyRequestContext, requestFollyContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
}

TEST(FastHandlerCallbackTest, ThrowingMoveResultRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<ThrowingMoveValue>>(
        &onThrowingMoveResult,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        &executor,
        nullptr);
    cb->result(ThrowingMoveValue{123});
  }

  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastValue, 123);
}

TEST(FastHandlerCallbackTest, InlineResultDoesNotMoveReturnValueAgain) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<ThrowingMoveValue>>(
      &onThrowingMoveResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      &executor,
      nullptr);
  int moveCount = 0;

  {
    detail::HandlerExecutorScope scope(&executor);
    cb->result(ThrowingMoveValue{123, &moveCount});
  }

  EXPECT_EQ(moveCount, 0);
  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastValue, 123);
}

TEST(FastHandlerCallbackTest, ResultAlreadyOnConfiguredExecutorRunsInline) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  auto requestContext = makeThriftRequestContext(evb);
  auto* const requestFollyContext =
      requestContext->getFollyRequestContext().get();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      &executor,
      std::move(requestContext));

  {
    detail::HandlerExecutorScope scope(&executor);
    cb->result(123);
  }

  EXPECT_EQ(rec->resultCount, 1);
  EXPECT_EQ(rec->lastFollyRequestContext, requestFollyContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
  EXPECT_EQ(executor.drain(), 0);
}

TEST(FastHandlerCallbackTest, ExceptionRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, rec.get(), kStreamId, evb, &executor, nullptr);

  cb->exception(
      folly::make_exception_wrapper<TApplicationException>(
          TApplicationException::UNKNOWN_METHOD, "boom"));

  EXPECT_EQ(rec->exceptionCount, 0);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_NE(rec->lastExceptionMessage.find("boom"), std::string::npos);
}

TEST(FastHandlerCallbackTest, AppErrorRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  bool adapterDestroyed = false;
  auto rec = makeRecorder(evb, &adapterDestroyed);
  folly::ManualExecutor executor;
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, rec.get(), kStreamId, evb, &executor, nullptr);

  cb->sendAppError(folly::make_exception_wrapper<TApplicationException>());
  cb.reset();
  rec.reset();

  EXPECT_FALSE(adapterDestroyed);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_FALSE(adapterDestroyed);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_TRUE(adapterDestroyed);
}

TEST(
    FastHandlerCallbackTest,
    ExceptionInvokesExceptionFnAndSuppressesDestructor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    cb->exception(
        folly::make_exception_wrapper<TApplicationException>(
            TApplicationException::UNKNOWN_METHOD, "boom"));
  }
  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastStreamId, kStreamId);
  EXPECT_NE(rec->lastExceptionMessage.find("boom"), std::string::npos);
}

TEST(FastHandlerCallbackTest, DestructorFiresExceptionWhenNotCompleted) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    // Drop without completing — destructor must synthesize an error so the
    // peer never hangs.
  }
  EXPECT_EQ(rec->resultCount, 0);
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastStreamId, kStreamId);
  EXPECT_NE(rec->lastExceptionMessage.find("not completed"), std::string::npos);
}

TEST(FastHandlerCallbackTest, DestructorErrorRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  auto requestContext = makeThriftRequestContext(evb);
  auto* const requestFollyContext =
      requestContext->getFollyRequestContext().get();
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        &executor,
        std::move(requestContext));
    cb->markHandlerStarted();
  }

  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->exceptionCount, 0);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastFollyRequestContext, requestFollyContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
  EXPECT_NE(rec->lastExceptionMessage.find("not completed"), std::string::npos);
}

TEST(FastHandlerCallbackTest, VoidDoneInvokesDoneFnAndSuppressesDestructor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
        &onDone, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    cb->done();
  }
  EXPECT_EQ(rec->doneCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->doneCount, 1);
  EXPECT_EQ(rec->exceptionCount, 0);
  EXPECT_EQ(rec->lastStreamId, kStreamId);
}

TEST(FastHandlerCallbackTest, VoidDoneRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  auto requestContext = makeThriftRequestContext(evb);
  auto* const requestFollyContext =
      requestContext->getFollyRequestContext().get();
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
        &onDone,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        &executor,
        std::move(requestContext));
    cb->done();
  }

  EXPECT_EQ(rec->doneCount, 0);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_EQ(rec->doneCount, 1);
  EXPECT_EQ(rec->lastFollyRequestContext, requestFollyContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
}

TEST(FastHandlerCallbackTest, VoidExceptionRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  folly::ManualExecutor executor;
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone, &onException, rec.get(), kStreamId, evb, &executor, nullptr);

  cb->exception(
      folly::make_exception_wrapper<TApplicationException>(
          TApplicationException::UNKNOWN_METHOD, "boom"));

  EXPECT_EQ(rec->exceptionCount, 0);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_NE(rec->lastExceptionMessage.find("boom"), std::string::npos);
}

TEST(FastHandlerCallbackTest, VoidAppErrorRunsOnConfiguredExecutor) {
  folly::EventBase evb;
  bool adapterDestroyed = false;
  auto rec = makeRecorder(evb, &adapterDestroyed);
  folly::ManualExecutor executor;
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone, &onException, rec.get(), kStreamId, evb, &executor, nullptr);

  cb->sendAppError(folly::make_exception_wrapper<TApplicationException>());
  cb.reset();
  rec.reset();

  EXPECT_FALSE(adapterDestroyed);
  EXPECT_EQ(executor.drain(), 1);
  EXPECT_FALSE(adapterDestroyed);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_TRUE(adapterDestroyed);
}

TEST(FastHandlerCallbackTest, VoidDestructorFiresExceptionWhenNotCompleted) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
        &onDone, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
  }
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->doneCount, 0);
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_NE(rec->lastExceptionMessage.find("not completed"), std::string::npos);
}

TEST(FastHandlerCallbackTest, GetEventBaseReturnsConfiguredEventBase) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
  EXPECT_EQ(cb->getEventBase(), &evb);
  cb->result(0); // suppress destructor exception
}

TEST(FastHandlerCallbackTest, RequestContextAccessorReturnsStoredPointer) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto requestContext = makeThriftRequestContext(evb);
  auto* requestContextPtr = requestContext.get();
  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      rec.get(),
      kStreamId,
      evb,
      nullptr,
      std::move(requestContext));
  EXPECT_EQ(cb->requestContext(), requestContextPtr);
  cb->result(0); // suppress destructor exception
}

// An exception reply is a response like any other: it must carry the same
// per-request context a success reply does, or write-side handlers (checksum
// today, response headers next) silently skip every error response.
TEST(FastHandlerCallbackTest, ExceptionForwardsRequestContextToThunk) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto requestContext = makeThriftRequestContext(evb);
  auto* requestContextPtr = requestContext.get();
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        nullptr,
        std::move(requestContext));
    cb->exception(
        folly::make_exception_wrapper<TApplicationException>(
            TApplicationException::UNKNOWN_METHOD, "boom"));
  }
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastRequestContext, requestContextPtr);
}

// The dropped-callback path synthesizes its own error, so it has to hand the
// context over too.
TEST(FastHandlerCallbackTest, UncompletedDestructorForwardsRequestContext) {
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  auto requestContext = makeThriftRequestContext(evb);
  auto* requestContextPtr = requestContext.get();
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
        &onDone,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        nullptr,
        std::move(requestContext));
  }
  EXPECT_EQ(rec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastRequestContext, requestContextPtr);
}

TEST(
    FastHandlerCallbackTest,
    OffThreadCallbackDropDestroysRequestContextOnEventBase) {
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  folly::ScopedEventBaseThread evbThread;
  auto* evb = evbThread.getEventBase();
  RecordingAdapterPtr rec;
  FastHandlerCallbackPtr<int> cb;
  const ThriftRequestContext* requestContextPtr{nullptr};
  folly::RequestContext* requestFollyContext{nullptr};
  evb->runInEventBaseThreadAndWait([&] {
    rec = makeRecorder(*evb);
    auto requestContext = makeThriftRequestContext(*evb);
    requestContextPtr = requestContext.get();
    requestFollyContext = requestContext->getFollyRequestContext().get();
    cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult,
        &onException,
        rec.get(),
        kStreamId,
        *evb,
        nullptr,
        std::move(requestContext));
  });

  cb->markHandlerStarted();
  cb.reset();
  evb->runInEventBaseThreadAndWait([] {});

  EXPECT_EQ(rec->exceptionCount, 1);
  EXPECT_EQ(rec->lastRequestContext, requestContextPtr);
  EXPECT_EQ(rec->lastFollyRequestContext, requestFollyContext);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
  evb->runInEventBaseThreadAndWait([&] { rec.reset(); });
}

// =============================================================================
// Force-close behavior: FHC keeps adapter alive across straggler completions
// =============================================================================

TEST(FastHandlerCallbackTest, OutlivingFHCKeepsAdapterAlive) {
  // Simulates the force-close scenario: the upper layer drops its
  // adapter Ptr while an FHC is still alive. The FHC's DG must hold
  // the adapter object alive so the straggler completion is safe.
  folly::EventBase evb;
  bool adapterDestroyed = false;
  auto rec = makeRecorder(evb, &adapterDestroyed);
  RecordingAdapter* recPtr = rec.get();

  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, recPtr, kStreamId, evb, nullptr, nullptr);

  // Owner drops its Ptr while the FHC is still alive — the FHC's
  // adapterGuard_ must hold the adapter live.
  rec.reset();
  EXPECT_FALSE(adapterDestroyed);

  // Recorder is still alive: the static dispatch fn writes into it
  // successfully (would UAF if adapter had been freed).
  folly::DelayedDestruction::DestructorGuard observationGuard(nullptr);
  runOnEventBaseForTest(evb, [&] {
    observationGuard = folly::DelayedDestruction::DestructorGuard(recPtr);
  });
  cb->result(99);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(recPtr->resultCount, 1);
  EXPECT_EQ(recPtr->lastValue, 99);

  cb.reset();
  EXPECT_FALSE(adapterDestroyed);
  runOnEventBaseForTest(evb, [&] { observationGuard = nullptr; });
  EXPECT_TRUE(adapterDestroyed);
}

TEST(FastHandlerCallbackTest, UncompletedFHCDestructorIsSafeAfterOwnerDrop) {
  // FHC dtor synthesizes an INTERNAL_ERROR and dispatches it through
  // the adapter. After the upper-layer Ptr is dropped, the FHC's
  // adapterGuard_ must keep the adapter alive across this dispatch.
  // ASAN would catch a UAF here; passing means the lifetime chain is
  // correct.
  //
  // We hold a separate DG so the adapter survives past the FHC's
  // destruction, letting us inspect the recorded exception state.
  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  RecordingAdapter* recPtr = rec.get();

  auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, recPtr, kStreamId, evb, nullptr, nullptr);

  // Test-only: keep the adapter alive past cb.reset() so we can
  // observe state. In production, dropping the owner Ptr leaves only
  // the FHC's DG; the adapter destructs the moment the FHC does.
  folly::DelayedDestruction::DestructorGuard keepAlive(nullptr);
  runOnEventBaseForTest(evb, [&] {
    keepAlive = folly::DelayedDestruction::DestructorGuard(recPtr);
  });
  rec.reset();
  cb.reset();
  runOnEventBaseForTest(evb, [] {});

  EXPECT_EQ(recPtr->exceptionCount, 1);
  EXPECT_NE(
      recPtr->lastExceptionMessage.find("not completed"), std::string::npos);
  runOnEventBaseForTest(evb, [&] { keepAlive = nullptr; });
}

TEST(FastHandlerCallbackTest, IdleExecutorRejectionDefersFallback) {
  folly::EventBase evb;
  RejectingExecutor executor;
  int calls = 0;

  runOnHandlerExecutorForTest(&executor, evb, [&]() noexcept { ++calls; });
  EXPECT_EQ(calls, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(calls, 1);
}

TEST(
    FastHandlerCallbackTest,
    CallbackConstructionRequiresBindingAndActiveDomain) {
  folly::EventBase evb;
  folly::EventBase otherEvb;
  RecordingAdapterPtr unbound(
      new RecordingAdapter(), RecordingAdapterDeleter{&evb});
  EXPECT_DEATH(
      {
        auto cb = makeFastHandlerCallback<FastHandlerCallback<int>>(
            &onResult,
            &onException,
            unbound.get(),
            kStreamId,
            evb,
            nullptr,
            nullptr);
      },
      "executionDomain_");

  auto rec = makeRecorder(evb);
  EXPECT_DEATH(
      {
        auto cb = makeFastHandlerCallback<FastHandlerCallback<void>>(
            &onDone,
            &onException,
            rec.get(),
            kStreamId,
            otherEvb,
            nullptr,
            nullptr);
      },
      "eventBase");
  EXPECT_DEATH(
      {
        auto cb = makeFastHandlerCallback<FastHandlerCallback<int>>(
            &onResult,
            &onException,
            rec.get(),
            kStreamId,
            evb,
            nullptr,
            nullptr);
      },
      "inRunningDomainThread");
}

TEST(FastHandlerCallbackTest, CallbacksDeferIdleCompletionAndDrop) {
  folly::EventBase evb;
  auto intRec = makeRecorder(evb);
  auto voidRec = makeRecorder(evb);
  auto intCb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, intRec.get(), kStreamId, evb, nullptr, nullptr);
  auto voidCb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone, &onException, voidRec.get(), kStreamId, evb, nullptr, nullptr);

  intCb->result(123);
  voidCb->done();
  intCb.reset();
  voidCb.reset();
  EXPECT_EQ(intRec->resultCount, 0);
  EXPECT_EQ(voidRec->doneCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(intRec->resultCount, 1);
  EXPECT_EQ(intRec->lastValue, 123);
  EXPECT_EQ(voidRec->doneCount, 1);
  EXPECT_EQ(intRec->exceptionCount, 0);
  EXPECT_EQ(voidRec->exceptionCount, 0);

  auto droppedIntRec = makeRecorder(evb);
  auto droppedVoidRec = makeRecorder(evb);
  auto droppedIntCb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      droppedIntRec.get(),
      kStreamId,
      evb,
      nullptr,
      nullptr);
  auto droppedVoidCb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone,
      &onException,
      droppedVoidRec.get(),
      kStreamId,
      evb,
      nullptr,
      nullptr);
  droppedIntCb.reset();
  droppedVoidCb.reset();
  EXPECT_EQ(droppedIntRec->exceptionCount, 0);
  EXPECT_EQ(droppedVoidRec->exceptionCount, 0);
  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(droppedIntRec->exceptionCount, 1);
  EXPECT_EQ(droppedVoidRec->exceptionCount, 1);
  EXPECT_EQ(droppedIntRec->resultCount, 0);
  EXPECT_EQ(droppedVoidRec->doneCount, 0);
}

TEST(FastHandlerCallbackTest, CompletedCallbacksOutliveDestroyedAdapters) {
  folly::EventBase evb;
  bool intAdapterDestroyed = false;
  bool voidAdapterDestroyed = false;
  auto intRec = makeRecorder(evb, &intAdapterDestroyed);
  auto voidRec = makeRecorder(evb, &voidAdapterDestroyed);
  auto intCb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, intRec.get(), kStreamId, evb, nullptr, nullptr);
  auto voidCb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone, &onException, voidRec.get(), kStreamId, evb, nullptr, nullptr);

  intCb->sendAppError(folly::make_exception_wrapper<TApplicationException>());
  voidCb->sendAppError(folly::make_exception_wrapper<TApplicationException>());
  intRec.reset();
  voidRec.reset();
  runOnEventBaseForTest(evb, [] {});
  ASSERT_TRUE(intAdapterDestroyed);
  ASSERT_TRUE(voidAdapterDestroyed);

  std::thread dropCompleted([&] {
    intCb.reset();
    voidCb.reset();
  });
  dropCompleted.join();
}

TEST(
    FastHandlerCallbackTest,
    AbandonedCallbacksReleaseRetainedRequestContextsInDomain) {
  folly::RequestContextScopeGuard callerGuard;
  auto* const callerContext = folly::RequestContext::try_get();
  folly::EventBase evb;
  ExtensionLayoutBuilder layoutBuilder;
  layoutBuilder.addOwned<CallbackCleanupExtension::RequestState>(
      CallbackCleanupExtension::kId);
  auto layout = std::move(layoutBuilder).build();
  int intRequestDestroyed = 0;
  int voidRequestDestroyed = 0;
  RecorderDestruction intDestruction;
  RecorderDestruction voidDestruction;
  auto intRec = makeRecorder(evb, nullptr, &intDestruction);
  auto voidRec = makeRecorder(evb, nullptr, &voidDestruction);
  auto* intAdapter = intRec.get();
  auto* voidAdapter = voidRec.get();
  auto intRequest = makeThriftRequestContext(evb);
  auto voidRequest = makeThriftRequestContext(evb);
  intRequest->installExtensions(layout);
  voidRequest->installExtensions(layout);
  intRequest->emplaceState<CallbackCleanupExtension>(
      &intRequestDestroyed, intRequest->getFollyRequestContext().get());
  voidRequest->emplaceState<CallbackCleanupExtension>(
      &voidRequestDestroyed, voidRequest->getFollyRequestContext().get());
  auto intCb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      intAdapter,
      kStreamId,
      evb,
      nullptr,
      std::move(intRequest));
  auto voidCb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone,
      &onException,
      voidAdapter,
      kStreamId,
      evb,
      nullptr,
      std::move(voidRequest));
  intRec.reset();
  voidRec.reset();
  EXPECT_EQ(intDestruction.count, 0);
  EXPECT_EQ(voidDestruction.count, 0);

  intCb.reset();
  voidCb.reset();
  EXPECT_EQ(intRequestDestroyed, 0);
  EXPECT_EQ(voidRequestDestroyed, 0);
  EXPECT_EQ(intDestruction.count, 0);
  EXPECT_EQ(voidDestruction.count, 0);

  runOnEventBaseForTest(evb, [] {});
  EXPECT_EQ(intRequestDestroyed, 1);
  EXPECT_EQ(voidRequestDestroyed, 1);
  EXPECT_EQ(intDestruction.count, 1);
  EXPECT_EQ(voidDestruction.count, 1);
  EXPECT_EQ(intDestruction.exceptionCount, 1);
  EXPECT_EQ(voidDestruction.exceptionCount, 1);
  EXPECT_EQ(folly::RequestContext::try_get(), callerContext);
}

TEST(
    FastHandlerCallbackTest,
    EventBaseCanDrainNullContextCallbacksOnAnotherThread) {
  folly::EventBase evb;
  RecorderDestruction intDestruction;
  RecorderDestruction voidDestruction;
  auto intRec = makeRecorder(evb, nullptr, &intDestruction);
  auto voidRec = makeRecorder(evb, nullptr, &voidDestruction);
  auto* intAdapter = intRec.get();
  auto* voidAdapter = voidRec.get();
  auto intCb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult, &onException, intAdapter, kStreamId, evb, nullptr, nullptr);
  auto voidCb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone, &onException, voidAdapter, kStreamId, evb, nullptr, nullptr);
  intRec.reset();
  voidRec.reset();
  EXPECT_EQ(intDestruction.count, 0);
  EXPECT_EQ(voidDestruction.count, 0);

  std::thread cleanup([&] {
    intCb.reset();
    voidCb.reset();
    EXPECT_EQ(intDestruction.count, 0);
    EXPECT_EQ(voidDestruction.count, 0);
    runOnEventBaseForTest(evb, [] {});
  });
  cleanup.join();
  EXPECT_EQ(intDestruction.count, 1);
  EXPECT_EQ(voidDestruction.count, 1);
  EXPECT_EQ(intDestruction.exceptionCount, 1);
  EXPECT_EQ(voidDestruction.exceptionCount, 1);
}

TEST(FastHandlerCallbackTest, RetainedRequestContextsRequireCreatorThread) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  folly::EventBase evb;
  auto intRec = makeRecorder(evb);
  auto voidRec = makeRecorder(evb);
  auto* intAdapter = intRec.get();
  auto* voidAdapter = voidRec.get();
  auto intCb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
      &onResult,
      &onException,
      intAdapter,
      kStreamId,
      evb,
      nullptr,
      makeThriftRequestContext(evb));
  auto voidCb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
      &onDone,
      &onException,
      voidAdapter,
      kStreamId,
      evb,
      nullptr,
      makeThriftRequestContext(evb));
  intRec.reset();
  voidRec.reset();

  EXPECT_DEATH(
      {
        std::thread foreign(
            [&] { runOnEventBaseForTest(evb, [&] { intCb.reset(); }); });
        foreign.join();
      },
      "canDestroyOnCurrentThread");
  EXPECT_DEATH(
      {
        std::thread foreign(
            [&] { runOnEventBaseForTest(evb, [&] { voidCb.reset(); }); });
        foreign.join();
      },
      "canDestroyOnCurrentThread");

  runOnEventBaseForTest(evb, [&] {
    intCb.reset();
    voidCb.reset();
  });
}

TEST(
    FastHandlerCallbackTest,
    EvbInlinePathSkipsKeepAliveAndOffThreadFallsBackLazily) {
  alarm(30);
  SCOPE_EXIT {
    alarm(0);
  };

  folly::EventBase evb;
  auto rec = makeRecorder(evb);
  const auto baselineCount = evb.loopKeepAliveCount();

  // 1. EVB inline path (no CPU executor, no cancellation): zero KeepAlive
  // atomics on both <int> and <void>.
  runOnEventBaseForTest(evb, [&] {
    auto cb = makeFastHandlerCallback<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    cb->result(42);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    cb.reset();
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    EXPECT_EQ(rec->resultCount, 1);
    EXPECT_EQ(rec->lastValue, 42);
  });
  runOnEventBaseForTest(evb, [&] {
    auto cb = makeFastHandlerCallback<FastHandlerCallback<void>>(
        &onDone, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    cb->done();
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    cb.reset();
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    EXPECT_EQ(rec->doneCount, 1);
  });

  // 2. CPU executor path still acquires KeepAlive eagerly.
  {
    folly::ManualExecutor cpuExec;
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, &cpuExec, nullptr);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount + 1);
    cb->result(7);
    cpuExec.drain();
    cb.reset();
    runOnEventBaseForTest(evb, [] {});
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
  }

  // 3. Cancellation-enabled request still acquires KeepAlive eagerly.
  {
    auto reqCtx = makeThriftRequestContext(evb);
    reqCtx->enableCancellation();
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult,
        &onException,
        rec.get(),
        kStreamId,
        evb,
        nullptr,
        std::move(reqCtx));
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount + 1);
    runOnEventBaseForTest(evb, [&] {
      cb->result(8);
      cb.reset();
    });
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
  }

  // 4. EVB callback moved to another thread acquires KeepAlive lazily on
  // off-thread completion and off-thread uncompleted destruction.
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<int>>(
        &onResult, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    std::thread worker([cb = std::move(cb)]() mutable {
      cb->result(123);
      cb.reset();
    });
    worker.join();
    runOnEventBaseForTest(evb, [] {});
    EXPECT_EQ(rec->lastValue, 123);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
  }
  {
    auto cb = makeCallbackOnEventBase<FastHandlerCallback<void>>(
        &onDone, &onException, rec.get(), kStreamId, evb, nullptr, nullptr);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
    std::thread worker([cb = std::move(cb)]() mutable { cb.reset(); });
    worker.join();
    runOnEventBaseForTest(evb, [] {});
    EXPECT_EQ(rec->exceptionCount, 1);
    EXPECT_EQ(evb.loopKeepAliveCount(), baselineCount);
  }
}

} // namespace apache::thrift::fast_thrift::thrift
