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
 * BatchingFrameHandler - Outbound handler for write coalescing.
 *
 * Batches multiple IOBuf frames together into a chain to reduce syscall
 * overhead. Flushes based on configurable thresholds:
 * - Byte threshold: Flush when accumulated bytes exceed maxPendingBytes
 * - Frame threshold: Flush when frame count exceeds maxPendingFrames
 * - Event loop tick: Schedule LoopCallback to flush at end of iteration
 *
 * This handler implements the channel_pipeline OutboundHandler concept.
 *
 * Input:  std::unique_ptr<folly::IOBuf> (individual frames)
 * Output: std::unique_ptr<folly::IOBuf> (chained batch of frames)
 */

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Common.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/TypeErasedBox.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/BatchingHandlerConfig.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/handler/WriteCompletionTracker.h>
#include <thrift/lib/cpp2/fast_thrift/frame/write/util/BatchFlushScheduler.h>

#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>

#include <functional>
#include <stdexcept>
#include <type_traits>

namespace apache::thrift::fast_thrift::frame::write::handler {

/**
 * BatchingFrameHandler - Composable outbound handler for write coalescing.
 *
 * Templated on a `WriteCompletionTracker`-satisfying type (see
 * WriteCompletionTracker.h). The default `NoOpWriteCompletionTracker` makes
 * the three hook sites (onWrite, doFlush, typed event) fully no-op and the
 * compiler elides them. Pipelines that need per-write completion notifications
 * instantiate `BatchingFrameHandlerT<RealTracker>` and the same hooks drive
 * the tracker.
 *
 * Thread Safety: Not thread-safe. Assumes single-threaded EventBase access.
 */
template <
    WriteCompletionTracker Tracker = NoOpWriteCompletionTracker,
    typename FlushEvent = typename Tracker::FlushWritesEventType>
class BatchingFrameHandlerT {
 public:
  using ExecutionDomainType = channel_pipeline::EvbExecutionDomain;
  using Scheduler = util::BatchFlushScheduler;

  explicit BatchingFrameHandlerT(BatchingHandlerConfig config = {}) noexcept
      : config_(config),
        scheduler_(Scheduler::DeferredFlushMode::EndOfCurrentLoop) {}

  ~BatchingFrameHandlerT() { scheduler_.cancelAll(); }

  BatchingFrameHandlerT(const BatchingFrameHandlerT&) = delete;
  BatchingFrameHandlerT& operator=(const BatchingFrameHandlerT&) = delete;
  BatchingFrameHandlerT(BatchingFrameHandlerT&&) = delete;
  BatchingFrameHandlerT& operator=(BatchingFrameHandlerT&&) = delete;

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
  [[nodiscard]] apache::thrift::fast_thrift::channel_pipeline::Result onWrite(
      Context& ctx,
      apache::thrift::fast_thrift::channel_pipeline::TypeErasedBox&&
          msg) noexcept {
    auto frame = msg.take<std::unique_ptr<folly::IOBuf>>();

    if (!frame) {
      return apache::thrift::fast_thrift::channel_pipeline::Result::Success;
    }

    size_t frameSize = frame->computeChainDataLength();

    // Append to batch chain (zero-copy)
    appendToBatch(std::move(frame));
    pendingBytes_ += frameSize;
    ++pendingFrames_;
    tracker_.onWrite();

    // Check flush thresholds
    if (pendingBytes_ >= config_.maxPendingBytes ||
        pendingFrames_ >= config_.maxPendingFrames) {
      return flushNow(ctx);
    }

    // Schedule flush for end of event loop iteration
    scheduleFlushIfNeeded();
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
    if (batch_) {
      (void)flushNow(ctx);
    }
  }

  template <channel_pipeline::PipelineEvent E, typename Context>
    requires(!std::is_void_v<typename E::Payload>)
  void on(Context& ctx, const typename E::Payload& event) noexcept {
    tracker_.template on<E>(ctx, event);
  }

  // ===========================================================================
  // Flush list
  // ===========================================================================

  // An intrusive list of deferred flush callbacks. Each handler enqueues at
  // most one scheduler-owned entry.
  using FlushList = typename Scheduler::FlushList;

  // Redirects the end-of-loop flush from the EventBase to a caller-owned list.
  //
  // By default the batcher schedules its deferred flush on the EventBase, which
  // runs it at the end of the current loop iteration. When a flush list is
  // provided, the batcher enqueues onto that list instead of self-scheduling,
  // handing the caller control over when the buffered writes are flushed (the
  // caller drains the list). Frame and byte threshold flushes remain immediate
  // and do not enqueue onto the list.
  //
  // The list must outlive this handler. Pass nullptr to restore EventBase
  // scheduling.
  void setFlushList(FlushList* flushList) noexcept {
    scheduler_.setFlushList(flushList);
    if (batch_) {
      scheduleFlushIfNeeded();
    }
  }

  // ===========================================================================
  // Accessors (for testing)
  // ===========================================================================

  size_t pendingBytes() const noexcept { return pendingBytes_; }
  size_t pendingFrames() const noexcept { return pendingFrames_; }
  bool isScheduled() const noexcept {
    return scheduler_.hasScheduledDeferredFlush();
  }
  bool hasPendingData() const noexcept { return batch_ != nullptr; }
  bool isBackpressured() const noexcept { return backpressured_; }
  Tracker& tracker() noexcept { return tracker_; }

 private:
  /**
   * Append a frame to the batch chain.
   *
   * Uses IOBuf::prependChain() for zero-copy chaining.
   * New frames are appended to the end of the chain.
   */
  void appendToBatch(std::unique_ptr<folly::IOBuf> frame) noexcept {
    if (!batch_) {
      batch_ = std::move(frame);
    } else {
      // Append to end of chain (prependChain adds to tail)
      batch_->prependChain(std::move(frame));
    }
  }

  void scheduleFlushIfNeeded() noexcept { scheduler_.scheduleDeferredFlush(); }

  void cancelLoopCallbackIfScheduled() noexcept {
    scheduler_.cancelDeferredFlush();
  }

  void clearPendingState() noexcept {
    cancelLoopCallbackIfScheduled();
    batch_.reset();
    pendingBytes_ = 0;
    pendingFrames_ = 0;
    tracker_.onDiscard();
    backpressured_ = false;
  }

  template <typename Context>
  apache::thrift::fast_thrift::channel_pipeline::Result flushNow(
      Context& ctx) noexcept {
    cancelLoopCallbackIfScheduled();
    return doFlush(ctx);
  }

  template <typename Context>
  void flushAndPropagateErrors(Context& ctx) noexcept {
    const channel_pipeline::Result result = doFlush(ctx);
    // A close in the flush removes the handler, and its context is valid only
    // until then.
    if (result == channel_pipeline::Result::Error && !removed_) {
      ctx.fireException(
          folly::make_exception_wrapper<std::runtime_error>(
              "BatchingFrameHandler: downstream write failed"));
    }
  }

  template <typename Context>
  [[nodiscard]] apache::thrift::fast_thrift::channel_pipeline::Result doFlush(
      Context& ctx) noexcept {
    if (!batch_) {
      return apache::thrift::fast_thrift::channel_pipeline::Result::Success;
    }

    // Move batch to TypeErasedBox and send downstream
    auto batchToSend = std::move(batch_);
    pendingBytes_ = 0;
    pendingFrames_ = 0;
    tracker_.onFlush();
    if (config_.coalesceOnFlush) {
      batchToSend->coalesce();
    }

    const uint32_t generation = queueGeneration_;
    auto result = ctx.fireWrite(
        apache::thrift::fast_thrift::channel_pipeline::TypeErasedBox(
            std::move(batchToSend)));

    // A deactivate or a close in this write dropped the pending frames, so the
    // handler arms no write-ready wait after it.
    if (queueGeneration_ != generation) {
      return result;
    }
    if (result ==
        apache::thrift::fast_thrift::channel_pipeline::Result::Backpressure) {
      backpressured_ = true;
      ctx.awaitWriteReady();
    }

    if (result != channel_pipeline::Result::Error && backpressured_) {
      return channel_pipeline::Result::Backpressure;
    }
    return result;
  }

  BatchingHandlerConfig config_;
  Scheduler scheduler_;

  size_t pendingBytes_{0};
  size_t pendingFrames_{0};

  // The accumulated batch of frames (IOBuf chain)
  std::unique_ptr<folly::IOBuf> batch_;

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
using BatchingFrameHandler = BatchingFrameHandlerT<NoOpWriteCompletionTracker>;

} // namespace apache::thrift::fast_thrift::frame::write::handler
