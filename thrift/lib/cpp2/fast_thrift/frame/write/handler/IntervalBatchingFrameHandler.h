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

#pragma once

/**
 * IntervalBatchingFrameHandler - Outbound handler for interval-based write
 * batching.
 *
 * Mirrors WriteBatcher's batching semantics from thrift async within the
 * fast_thrift channel pipeline. Batches multiple IOBuf frames together using
 * IOBufQueue for O(1) appends, and flushes based on:
 * - Time interval: HHWheelTimer fires after configurable batchingInterval
 * - Frame count: Early flush when batchingSize frames are buffered
 * - Byte size: Early flush when batchingByteSize bytes are buffered
 *
 * When batchingInterval == 0, behaves like a LoopCallback-only batcher
 * (flushes at end of current event loop iteration).
 *
 * Input:  std::unique_ptr<folly::IOBuf> (individual frames)
 * Output: std::unique_ptr<folly::IOBuf> (coalesced batch)
 */

#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Handler.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/IntervalBatchingHandlerConfig.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/handler/WriteCompletionTracker.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/util/BatchFlushScheduler.h>

#include <functional>
#include <stdexcept>
#include <type_traits>

namespace apache::thrift::fast_thrift::frame::write::handler {

template <
    WriteCompletionTracker Tracker = NoOpWriteCompletionTracker,
    typename FlushEvent = typename Tracker::FlushWritesEventType>
class IntervalBatchingFrameHandlerT {
 public:
  using ExecutionDomainType = channel_pipeline::EvbExecutionDomain;
  using Scheduler = util::BatchFlushScheduler;

  explicit IntervalBatchingFrameHandlerT(
      IntervalBatchingHandlerConfig config = {}) noexcept
      : config_(std::move(config)),
        scheduler_(Scheduler::DeferredFlushMode::EndOfCurrentLoop) {}

  ~IntervalBatchingFrameHandlerT() { scheduler_.cancelAll(); }

  IntervalBatchingFrameHandlerT(const IntervalBatchingFrameHandlerT&) = delete;
  IntervalBatchingFrameHandlerT& operator=(
      const IntervalBatchingFrameHandlerT&) = delete;
  IntervalBatchingFrameHandlerT(IntervalBatchingFrameHandlerT&&) = delete;
  IntervalBatchingFrameHandlerT& operator=(IntervalBatchingFrameHandlerT&&) =
      delete;

  // ===========================================================================
  // HandlerLifecycle
  // ===========================================================================

  template <typename Context>
    requires std::same_as<
        typename Context::ExecutionDomainType,
        channel_pipeline::EvbExecutionDomain>
  void handlerAdded(Context& ctx) noexcept {
    scheduler_.setExecutionDomain(&ctx.executionDomain());
    scheduler_.setFlushFunction(
        [this, &ctx]() { flushAndPropagateErrors(ctx); });
  }

  template <typename Context>
  void handlerRemoved(Context& /*ctx*/) noexcept {
    removed_ = true;
    ++queueGeneration_;
    clearPendingState();
    scheduler_.setExecutionDomain(nullptr);
    scheduler_.clearFlushFunction();
    scheduler_.setFlushList(nullptr);
  }

  // ===========================================================================
  // OutboundHandler
  // ===========================================================================

  template <typename Context>
  [[nodiscard]] channel_pipeline::Result onWrite(
      Context& /*ctx*/, channel_pipeline::TypeErasedBox&& msg) noexcept {
    auto frame = msg.take<std::unique_ptr<folly::IOBuf>>();

    if (!frame) {
      return channel_pipeline::Result::Success;
    }

    size_t frameSize = frame->computeChainDataLength();

    bool wasEmpty = bufferedWritesQueue_.empty();
    bufferedWritesQueue_.append(std::move(frame));

    totalBytesBuffered_ += frameSize;
    ++bufferedWritesCount_;
    tracker_.onWrite();

    if (wasEmpty) {
      scheduleFlush();
    }

    if (shouldEarlyFlush()) {
      earlyFlush();
    }

    if (backpressured_) {
      return channel_pipeline::Result::Backpressure;
    }
    return channel_pipeline::Result::Success;
  }

  template <typename Context>
  void onPipelineInactive(Context& ctx) noexcept {
    ++queueGeneration_;
    if (backpressured_) {
      ctx.cancelAwaitWriteReady();
    }
    clearPendingState();
  }

  template <typename Context>
  void onWriteReady(Context& ctx) noexcept {
    backpressured_ = false;
    ctx.cancelAwaitWriteReady();
    flushAndPropagateErrors(ctx);
  }

  using PublishedEvents = typename Tracker::PublishedEvents;
  using SubscribedEvents = BatcherSubscribedEvents<Tracker, FlushEvent>;

  template <channel_pipeline::PipelineEvent E, typename Context>
    requires std::is_void_v<typename E::Payload>
  void on(Context& ctx) noexcept {
    static_assert(std::same_as<E, FlushEvent>);
    if (!bufferedWritesQueue_.empty()) {
      scheduler_.cancelAll();
      (void)doFlush(ctx);
    }
  }

  template <channel_pipeline::PipelineEvent E, typename Context>
    requires(!std::is_void_v<typename E::Payload>)
  void on(Context& ctx, const typename E::Payload& event) noexcept {
    tracker_.template on<E>(ctx, event);
  }

  /**
   * Synchronously flush all pending writes.
   * Cancels any scheduled callbacks and flushes immediately.
   */
  void drain() noexcept {
    if (bufferedWritesQueue_.empty()) {
      return;
    }
    scheduler_.cancelAll();
    scheduler_.flushNow();
  }

  // ===========================================================================
  // Flush list
  // ===========================================================================

  // An intrusive list of deferred flush callbacks. Each handler enqueues at
  // most one scheduler-owned entry.
  using FlushList = typename Scheduler::FlushList;

  // Redirects the deferred (end-of-loop) flush from the EventBase to a
  // caller-owned list.
  //
  // By default the batcher schedules its deferred flush on the EventBase, which
  // runs it at the end of the current loop iteration. When a flush list is
  // provided, the batcher enqueues onto that list instead of self-scheduling,
  // handing the caller control over when the buffered writes are flushed (the
  // caller drains the list). Frame and byte threshold flushes use the same
  // deferred path and are redirected to the list; the interval timer flush is
  // unaffected.
  //
  // The list must outlive this handler. Pass nullptr to restore EventBase
  // scheduling.
  void setFlushList(FlushList* flushList) noexcept {
    bool shouldScheduleDeferredFlush = needsDeferredFlush();
    scheduler_.setFlushList(flushList);
    if (shouldScheduleDeferredFlush) {
      scheduleDeferredFlush();
    }
  }

  // ===========================================================================
  // Accessors (for testing)
  // ===========================================================================

  size_t pendingBytes() const noexcept { return totalBytesBuffered_; }
  size_t pendingFrames() const noexcept { return bufferedWritesCount_; }
  bool empty() const noexcept { return bufferedWritesQueue_.empty(); }
  bool isBackpressured() const noexcept { return backpressured_; }
  Tracker& tracker() noexcept { return tracker_; }

 private:
  // ===========================================================================
  // Internals
  // ===========================================================================

  void scheduleFlush() noexcept {
    scheduler_.scheduleTimeout(config_.batchingInterval);
  }

  // Enqueues the deferred flush onto the caller-owned list when one is set,
  // otherwise self-schedules on the EventBase.
  void scheduleDeferredFlush() noexcept { scheduler_.scheduleDeferredFlush(); }

  bool needsDeferredFlush() const noexcept {
    if (bufferedWritesQueue_.empty()) {
      return false;
    }
    return config_.batchingInterval == std::chrono::milliseconds::zero() ||
        scheduler_.hasScheduledDeferredFlush();
  }

  bool shouldEarlyFlush() const noexcept {
    if (config_.batchingInterval == std::chrono::milliseconds::zero()) {
      return false;
    }
    return bufferedWritesCount_ >= config_.batchingSize ||
        (config_.batchingByteSize != 0 &&
         totalBytesBuffered_ >= config_.batchingByteSize);
  }

  void earlyFlush() noexcept { scheduler_.scheduleEarlyFlush(); }

  template <typename Context>
  void flushAndPropagateErrors(Context& ctx) noexcept {
    const channel_pipeline::Result result = doFlush(ctx);
    // A close in the flush removes the handler, and its context is valid only
    // until then.
    if (result == channel_pipeline::Result::Error && !removed_) {
      ctx.fireException(
          folly::make_exception_wrapper<std::runtime_error>(
              "IntervalBatchingFrameHandler: downstream write failed"));
    }
  }

  template <typename Context>
  [[nodiscard]] channel_pipeline::Result doFlush(Context& ctx) noexcept {
    auto batchToSend = bufferedWritesQueue_.move();
    if (!batchToSend) {
      return channel_pipeline::Result::Success;
    }

    bufferedWritesCount_ = 0;
    totalBytesBuffered_ = 0;
    tracker_.onFlush();

    const uint32_t generation = queueGeneration_;
    auto result =
        ctx.fireWrite(channel_pipeline::TypeErasedBox(std::move(batchToSend)));

    // A deactivate or a close in this write dropped the pending frames, so the
    // handler arms no write-ready wait after it.
    if (queueGeneration_ != generation) {
      return result;
    }
    if (result == channel_pipeline::Result::Backpressure) {
      backpressured_ = true;
      ctx.awaitWriteReady();
    }

    return result;
  }

  void clearPendingState() noexcept {
    scheduler_.cancelAll();
    bufferedWritesQueue_.move(); // discard
    bufferedWritesCount_ = 0;
    totalBytesBuffered_ = 0;
    tracker_.onDiscard();
    backpressured_ = false;
  }

  IntervalBatchingHandlerConfig config_;
  Scheduler scheduler_;

  // When set, deferred flushes enqueue here instead of on the EventBase.
  // Non-owning; the list outlives this handler (reset in handlerRemoved).
  FlushList* flushList_{nullptr};

  folly::IOBufQueue bufferedWritesQueue_{folly::IOBufQueue::cacheChainLength()};
  size_t bufferedWritesCount_{0};
  size_t totalBytesBuffered_{0};

  bool backpressured_{false};

  // Set by handlerRemoved(). A pipeline calls handlerRemoved() once per
  // handler and never adds the handler again, so nothing resets it.
  bool removed_{false};

  // Raised by onPipelineInactive() and handlerRemoved(), which drop the
  // pending frames and clear the backpressured state. A write that raised it
  // arms no write-ready wait. Nothing resets it, handlerAdded() included.
  uint32_t queueGeneration_{0};

  // Per-write tracker mixin; NoOp by default.
  [[no_unique_address]] Tracker tracker_{};
};

// Default specialization preserves the existing class name for callers that
// don't opt into per-write tracking.
using IntervalBatchingFrameHandler =
    IntervalBatchingFrameHandlerT<NoOpWriteCompletionTracker>;

} // namespace apache::thrift::fast_thrift::frame::write::handler
