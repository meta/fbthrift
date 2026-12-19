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

#include <thrift/lib/cpp2/fast_thrift/frame/write/handler/BatchingFrameHandler.h>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/EvbExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>

#include <gtest/gtest.h>
#include <folly/ExceptionWrapper.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/EventBase.h>
#include <folly/portability/GMock.h>

#include <cstdint>
#include <cstring>
#include <functional>
#include <tuple>
#include <vector>

#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/Event.h>

using namespace testing;

namespace apache::thrift::fast_thrift::frame::write::handler {
namespace {

// ============================================================================
// Test Utilities
// ============================================================================

std::unique_ptr<folly::IOBuf> makePayload(size_t size, char fillChar = 'X') {
  auto buf = folly::IOBuf::create(size);
  buf->append(size);
  std::memset(buf->writableData(), fillChar, size);
  return buf;
}

apache::thrift::fast_thrift::channel_pipeline::TypeErasedBox wrapFrame(
    std::unique_ptr<folly::IOBuf> buf) {
  return apache::thrift::fast_thrift::channel_pipeline::TypeErasedBox(
      std::move(buf));
}

// Drains a flush list the way a caller-owned poller does: move the list out so
// re-armed callbacks land on a fresh list, then pop-and-run each entry.
// Returns the number of batchers flushed.
size_t drainFlushList(BatchingFrameHandler::FlushList& list) {
  size_t drained = 0;
  auto callbacks = std::move(list);
  while (!callbacks.empty()) {
    auto& cb = callbacks.front();
    callbacks.pop_front();
    cb.runLoopCallback();
    ++drained;
  }
  return drained;
}

// ============================================================================
// Mock Context
// ============================================================================

class MockContext {
 public:
  using ExecutionDomainType = channel_pipeline::EvbExecutionDomain;

  explicit MockContext(folly::EventBase* evb) : executionDomain_(*evb) {}

  ExecutionDomainType& executionDomain() noexcept { return executionDomain_; }

  apache::thrift::fast_thrift::channel_pipeline::Result fireWrite(
      apache::thrift::fast_thrift::channel_pipeline::TypeErasedBox&& msg) {
    auto batch = msg.take<std::unique_ptr<folly::IOBuf>>();
    if (batch) {
      writtenBatches_.push_back(std::move(batch));
    }
    if (writeObserver_) {
      writeObserver_();
    }
    if (forceWriteError_) {
      return apache::thrift::fast_thrift::channel_pipeline::Result::Error;
    }
    if (writtenBatches_.size() > backpressureAt_) {
      return apache::thrift::fast_thrift::channel_pipeline::Result::
          Backpressure;
    }
    return apache::thrift::fast_thrift::channel_pipeline::Result::Success;
  }

  void fireException(folly::exception_wrapper&& e) noexcept {
    ++exceptionCount_;
    lastException_ = std::move(e);
  }

  void awaitWriteReady() { awaitWriteReadyCalled_ = true; }
  void cancelAwaitWriteReady() { awaitWriteReadyCalled_ = false; }
  void deactivate() {}

  void setBackpressureAt(size_t n) { backpressureAt_ = n; }
  void setForceWriteError(bool b) { forceWriteError_ = b; }
  // Runs inside each write, before the write returns its result.
  void setWriteObserver(std::function<void()> observer) {
    writeObserver_ = std::move(observer);
  }

  const std::vector<std::unique_ptr<folly::IOBuf>>& writtenBatches() const {
    return writtenBatches_;
  }

  size_t totalBytesWritten() const {
    size_t total = 0;
    for (const auto& batch : writtenBatches_) {
      if (batch) {
        total += batch->computeChainDataLength();
      }
    }
    return total;
  }

  bool awaitWriteReadyCalled() const { return awaitWriteReadyCalled_; }

  size_t exceptionCount() const { return exceptionCount_; }
  const folly::exception_wrapper& lastException() const {
    return lastException_;
  }

 private:
  ExecutionDomainType executionDomain_;
  std::vector<std::unique_ptr<folly::IOBuf>> writtenBatches_;
  std::function<void()> writeObserver_;
  size_t backpressureAt_{SIZE_MAX}; // Default: never backpressure
  bool awaitWriteReadyCalled_{false};
  bool forceWriteError_{false};
  size_t exceptionCount_{0};
  folly::exception_wrapper lastException_;
};

// ============================================================================
// Test Fixture
// ============================================================================

class BatchingFrameHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    evb_ = std::make_unique<folly::EventBase>();
    ctx_ = std::make_unique<MockContext>(evb_.get());
  }

  void runEventBaseLoop() { evb_->loopOnce(EVLOOP_NONBLOCK); }

  std::unique_ptr<folly::EventBase> evb_;
  std::unique_ptr<MockContext> ctx_;
};

// ============================================================================
// Basic Tests
// ============================================================================

TEST_F(BatchingFrameHandlerTest, SingleFrameFlushOnLoopTick) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Send single small frame
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));

  // Should be scheduled but not flushed yet
  EXPECT_TRUE(handler.isScheduled());
  EXPECT_TRUE(handler.hasPendingData());
  EXPECT_EQ(handler.pendingBytes(), 100);
  EXPECT_EQ(handler.pendingFrames(), 1);
  EXPECT_EQ(ctx_->writtenBatches().size(), 0);

  // Run event loop to trigger flush
  runEventBaseLoop();

  // Should have flushed
  EXPECT_FALSE(handler.isScheduled());
  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_EQ(handler.pendingBytes(), 0);
  EXPECT_EQ(handler.pendingFrames(), 0);
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 100);
}

TEST_F(BatchingFrameHandlerTest, MultipleFramesBatched) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Send multiple frames
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100, 'A')));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(200, 'B')));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(300, 'C')));

  // Should be scheduled with all frames accumulated
  EXPECT_TRUE(handler.isScheduled());
  EXPECT_EQ(handler.pendingBytes(), 600);
  EXPECT_EQ(handler.pendingFrames(), 3);
  EXPECT_EQ(ctx_->writtenBatches().size(), 0);

  // Run event loop to trigger flush
  runEventBaseLoop();

  // Should have flushed all in one batch
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 600);

  // Verify the batch is a chain
  const auto& batch = ctx_->writtenBatches()[0];
  EXPECT_TRUE(batch->isChained());
}

TEST_F(BatchingFrameHandlerTest, CoalesceOnFlushProducesContiguousBatch) {
  BatchingFrameHandler handler(
      BatchingHandlerConfig{
          .maxPendingBytes = 64 * 1024,
          .maxPendingFrames = 32,
          .coalesceOnFlush = true,
      });
  handler.handlerAdded(*ctx_);

  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100, 'A')));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(200, 'B')));
  runEventBaseLoop();

  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  const auto& batch = *CHECK_NOTNULL(ctx_->writtenBatches()[0].get());
  EXPECT_FALSE(batch.isChained());
  EXPECT_EQ(batch.computeChainDataLength(), 300);
}

TEST_F(BatchingFrameHandlerTest, FlushOnByteThreshold) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 500, // Small threshold
      .maxPendingFrames = 100,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Send frames that exceed byte threshold
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(200)));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(200)));

  // Not yet flushed
  EXPECT_EQ(ctx_->writtenBatches().size(), 0);

  // This should trigger flush (200 + 200 + 200 = 600 >= 500)
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(200)));

  // Should have flushed immediately
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 600);
  EXPECT_FALSE(handler.hasPendingData());
}

TEST_F(BatchingFrameHandlerTest, FlushOnFrameThreshold) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 1024 * 1024, // Large byte threshold
      .maxPendingFrames = 3, // Small frame threshold
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Send frames up to threshold
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10)));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10)));

  // Not yet flushed
  EXPECT_EQ(ctx_->writtenBatches().size(), 0);

  // This should trigger flush (3 frames >= threshold)
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10)));

  // Should have flushed immediately
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 30);
  EXPECT_FALSE(handler.hasPendingData());
}

TEST_F(BatchingFrameHandlerTest, EmptyFrameIgnored) {
  BatchingHandlerConfig config{};
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Send nullptr frame
  std::unique_ptr<folly::IOBuf> nullFrame;
  (void)handler.onWrite(
      *ctx_,
      apache::thrift::fast_thrift::channel_pipeline::TypeErasedBox(
          std::move(nullFrame)));

  // Should not have any pending data
  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_EQ(handler.pendingFrames(), 0);
}

// ============================================================================
// Backpressure Tests
// ============================================================================

TEST_F(BatchingFrameHandlerTest, BackpressureHandled) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 100,
      .maxPendingFrames = 2,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  ctx_->setBackpressureAt(0);

  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(50)));
  auto result = handler.onWrite(*ctx_, wrapFrame(makePayload(50)));

  EXPECT_EQ(
      result,
      apache::thrift::fast_thrift::channel_pipeline::Result::Backpressure);
  EXPECT_TRUE(ctx_->awaitWriteReadyCalled());
  EXPECT_TRUE(handler.isBackpressured());
  EXPECT_FALSE(handler.isScheduled());
}

// A handler below deactivates the pipeline inside a flush write that returns
// Backpressure.
TEST_F(BatchingFrameHandlerTest, ADeactivateInABackpressuredWriteArmsNoWait) {
  BatchingFrameHandler handler(BatchingHandlerConfig{});
  handler.handlerAdded(*ctx_);
  ctx_->setBackpressureAt(0);
  ctx_->setWriteObserver([&] { handler.onPipelineInactive(*ctx_); });
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(50)));

  runEventBaseLoop();
  ctx_->setWriteObserver(nullptr);

  EXPECT_THAT(
      std::tuple(
          ctx_->writtenBatches().size(),
          ctx_->awaitWriteReadyCalled(),
          handler.isBackpressured()),
      Eq(std::tuple(size_t{1}, false, false)));
}

TEST_F(BatchingFrameHandlerTest, DeactivateCancelsAnArmedWriteReadyWait) {
  BatchingFrameHandler handler(BatchingHandlerConfig{});
  handler.handlerAdded(*ctx_);
  ctx_->setBackpressureAt(0);
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(50)));
  runEventBaseLoop();

  handler.onPipelineInactive(*ctx_);

  EXPECT_THAT(
      std::tuple(ctx_->awaitWriteReadyCalled(), handler.isBackpressured()),
      Eq(std::tuple(false, false)));
}

// A close in a failed flush write removes the handler, so the flush reports
// nothing through its context. After a deactivate the handler stays, and the
// flush reports the failed write.
TEST_F(
    BatchingFrameHandlerTest, OnlyADeactivateInAFailedWriteFiresTheException) {
  const auto exceptionsAfterFailedWrite = [this](MockContext& ctx, bool close) {
    BatchingFrameHandler handler(BatchingHandlerConfig{});
    handler.handlerAdded(ctx);
    ctx.setForceWriteError(true);
    ctx.setWriteObserver([&] {
      if (close) {
        handler.handlerRemoved(ctx);
      } else {
        handler.onPipelineInactive(ctx);
      }
    });
    (void)handler.onWrite(ctx, wrapFrame(makePayload(50)));
    runEventBaseLoop();
    ctx.setWriteObserver(nullptr);
    return ctx.exceptionCount();
  };
  MockContext deactivatedCtx(evb_.get());

  EXPECT_THAT(
      std::tuple(
          exceptionsAfterFailedWrite(*ctx_, /*close=*/true),
          exceptionsAfterFailedWrite(deactivatedCtx, /*close=*/false)),
      Eq(std::tuple(size_t{0}, size_t{1})));
}

TEST_F(BatchingFrameHandlerTest, BackpressureStillSchedulesAcceptedFrames) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 100,
      .maxPendingFrames = 10,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  ctx_->setBackpressureAt(0);

  // Both writes together exceed the byte threshold, triggering a flush.
  // The transport receives the 120-byte batch but signals backpressure.
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(60)));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(60)));
  EXPECT_TRUE(handler.isBackpressured());
  EXPECT_FALSE(handler.isScheduled());
  EXPECT_EQ(ctx_->writtenBatches().size(), 1);

  // Pressure is reported upstream while accepted data keeps flushing.
  auto r = handler.onWrite(*ctx_, wrapFrame(makePayload(30)));
  EXPECT_EQ(
      r, apache::thrift::fast_thrift::channel_pipeline::Result::Backpressure);
  EXPECT_TRUE(handler.hasPendingData());
  EXPECT_EQ(handler.pendingFrames(), 1);
  EXPECT_TRUE(handler.isScheduled());
  EXPECT_EQ(ctx_->writtenBatches().size(), 1);
  runEventBaseLoop();
  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_EQ(ctx_->writtenBatches().size(), 2);
  EXPECT_TRUE(handler.isBackpressured());

  // Readiness clears pressure without retransmitting accepted data.
  ctx_->setBackpressureAt(SIZE_MAX);
  handler.onWriteReady(*ctx_);

  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_FALSE(handler.isBackpressured());
  ASSERT_EQ(ctx_->writtenBatches().size(), 2);
  EXPECT_EQ(ctx_->totalBytesWritten(), 150);
}

TEST_F(BatchingFrameHandlerTest, ThresholdFlushContinuesUnderBackpressure) {
  BatchingHandlerConfig config{.maxPendingBytes = 100, .maxPendingFrames = 10};
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);
  ctx_->setBackpressureAt(0);

  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(
        handler.onWrite(*ctx_, wrapFrame(makePayload(100))),
        channel_pipeline::Result::Backpressure);
  }

  EXPECT_EQ(ctx_->writtenBatches().size(), 3);
  EXPECT_EQ(ctx_->totalBytesWritten(), 300);
  EXPECT_FALSE(handler.hasPendingData());
}

TEST_F(BatchingFrameHandlerTest, WriteReadyResumesFlushing) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Accumulate some data
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  EXPECT_TRUE(handler.hasPendingData());

  // Simulate writeReady callback
  handler.onWriteReady(*ctx_);

  // Should have flushed
  EXPECT_FALSE(handler.hasPendingData());
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
}

// ============================================================================
// Lifecycle Tests
// ============================================================================

TEST_F(BatchingFrameHandlerTest, DeactivateCleansPendingData) {
  BatchingHandlerConfig config{};
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Accumulate data
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  EXPECT_TRUE(handler.hasPendingData());
  EXPECT_TRUE(handler.isScheduled());

  // Deactivate
  handler.onPipelineInactive(*ctx_);

  // Should have cleared everything
  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_FALSE(handler.isScheduled());
  EXPECT_EQ(handler.pendingBytes(), 0);
  EXPECT_EQ(handler.pendingFrames(), 0);
}

TEST_F(BatchingFrameHandlerTest, HandlerRemovedCleansPendingData) {
  BatchingHandlerConfig config{};
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Accumulate data
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  EXPECT_TRUE(handler.hasPendingData());

  // Remove handler
  handler.handlerRemoved(*ctx_);

  // Should have cleared everything
  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_FALSE(handler.isScheduled());
}

// ============================================================================
// Chain Integrity Tests
// ============================================================================

TEST_F(BatchingFrameHandlerTest, ChainedDataIntegrity) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Send frames with distinct content
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10, 'A')));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(20, 'B')));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(30, 'C')));

  runEventBaseLoop();

  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  const auto& batch = ctx_->writtenBatches()[0];

  // Verify total size
  EXPECT_EQ(batch->computeChainDataLength(), 60);

  // Coalesce and verify content
  auto coalesced = batch->cloneCoalescedAsValue();
  const uint8_t* data = coalesced.data();

  // First 10 bytes should be 'A'
  for (size_t i = 0; i < 10; ++i) {
    EXPECT_EQ(data[i], 'A') << "Byte " << i;
  }
  // Next 20 bytes should be 'B'
  for (size_t i = 10; i < 30; ++i) {
    EXPECT_EQ(data[i], 'B') << "Byte " << i;
  }
  // Last 30 bytes should be 'C'
  for (size_t i = 30; i < 60; ++i) {
    EXPECT_EQ(data[i], 'C') << "Byte " << i;
  }
}

TEST_F(BatchingFrameHandlerTest, MultipleBatchesAcrossFlushes) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 100,
      .maxPendingFrames = 100,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // First batch: triggers threshold
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(60)));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(60)));

  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->writtenBatches()[0]->computeChainDataLength(), 120);

  // Second batch: triggers on loop tick
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(30)));
  runEventBaseLoop();

  ASSERT_EQ(ctx_->writtenBatches().size(), 2);
  EXPECT_EQ(ctx_->writtenBatches()[1]->computeChainDataLength(), 30);
}

// ============================================================================
// Error Propagation Tests
// ============================================================================

TEST_F(BatchingFrameHandlerTest, LoopTickErrorFiresException) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Queue a frame below threshold so flush happens via loop callback
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  EXPECT_EQ(ctx_->exceptionCount(), 0);

  // Transport errors on the next fireWrite
  ctx_->setForceWriteError(true);
  runEventBaseLoop();

  EXPECT_EQ(ctx_->exceptionCount(), 1);
  EXPECT_TRUE(bool(ctx_->lastException()));
}

TEST_F(BatchingFrameHandlerTest, WriteReadyErrorFiresException) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  // Buffer data without flushing
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));

  // Transport errors when onWriteReady drives the flush
  ctx_->setForceWriteError(true);
  handler.onWriteReady(*ctx_);

  EXPECT_EQ(ctx_->exceptionCount(), 1);
  EXPECT_TRUE(bool(ctx_->lastException()));
}

// ============================================================================
// Flush List Tests
// ============================================================================

// With a flush list set, a below-threshold write enqueues onto the caller's
// list instead of the EventBase: the loop tick does nothing, and only draining
// the list flushes the batch.
TEST_F(BatchingFrameHandlerTest, FlushListRedirectsDeferredFlush) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  BatchingFrameHandler::FlushList flushList;
  handler.setFlushList(&flushList);

  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));

  // Enqueued on the caller's list, not the EventBase.
  EXPECT_TRUE(handler.isScheduled());
  EXPECT_FALSE(flushList.empty());

  // The EventBase has nothing scheduled — the loop tick must not flush.
  runEventBaseLoop();
  EXPECT_EQ(ctx_->writtenBatches().size(), 0);
  EXPECT_TRUE(handler.hasPendingData());

  // Draining the list runs the deferred flush.
  EXPECT_EQ(drainFlushList(flushList), 1);
  EXPECT_FALSE(handler.isScheduled());
  EXPECT_FALSE(handler.hasPendingData());
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 100);
}

// A threshold flush fires inline even when a flush list is set, and unlinks the
// batcher so no stale entry is left behind for the drain.
TEST_F(BatchingFrameHandlerTest, FlushListThresholdFlushUnlinks) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 1024 * 1024,
      .maxPendingFrames = 3,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  BatchingFrameHandler::FlushList flushList;
  handler.setFlushList(&flushList);

  // First two writes defer onto the list.
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10)));
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10)));
  EXPECT_FALSE(flushList.empty());

  // Third write crosses the frame threshold and flushes inline.
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(10)));
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 30);

  // The entry was removed from the list by the inline flush.
  EXPECT_TRUE(flushList.empty());
  EXPECT_FALSE(handler.isScheduled());
  EXPECT_EQ(drainFlushList(flushList), 0);
}

// A single flush list drives multiple batchers: one entry per batcher, and one
// drain flushes them all.
TEST_F(BatchingFrameHandlerTest, FlushListSharedAcrossBatchers) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler::FlushList flushList;

  BatchingFrameHandler handlerA(config);
  BatchingFrameHandler handlerB(config);
  handlerA.handlerAdded(*ctx_);
  MockContext ctxB(evb_.get());
  handlerB.handlerAdded(ctxB);
  handlerA.setFlushList(&flushList);
  handlerB.setFlushList(&flushList);

  (void)handlerA.onWrite(*ctx_, wrapFrame(makePayload(100)));
  (void)handlerB.onWrite(ctxB, wrapFrame(makePayload(200)));

  EXPECT_EQ(drainFlushList(flushList), 2);
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 100);
  ASSERT_EQ(ctxB.writtenBatches().size(), 1);
  EXPECT_EQ(ctxB.totalBytesWritten(), 200);
}

TEST_F(BatchingFrameHandlerTest, FlushListSwitchUnlinksPreviousList) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  BatchingFrameHandler::FlushList flushListA;
  BatchingFrameHandler::FlushList flushListB;
  handler.setFlushList(&flushListA);

  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  ASSERT_FALSE(flushListA.empty());

  handler.setFlushList(&flushListB);

  EXPECT_TRUE(flushListA.empty());
  EXPECT_FALSE(flushListB.empty());
  EXPECT_TRUE(handler.isScheduled());
  EXPECT_EQ(drainFlushList(flushListA), 0);
  EXPECT_EQ(drainFlushList(flushListB), 1);
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 100);
}

TEST_F(BatchingFrameHandlerTest, FlushListClearReschedulesOnEventBase) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  BatchingFrameHandler::FlushList flushList;
  handler.setFlushList(&flushList);
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  ASSERT_FALSE(flushList.empty());

  handler.setFlushList(nullptr);

  EXPECT_TRUE(flushList.empty());
  EXPECT_TRUE(handler.isScheduled());
  runEventBaseLoop();
  EXPECT_FALSE(handler.isScheduled());
  ASSERT_EQ(ctx_->writtenBatches().size(), 1);
  EXPECT_EQ(ctx_->totalBytesWritten(), 100);
}

TEST_F(BatchingFrameHandlerTest, HandlerRemovedUnlinksFlushList) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler handler(config);
  handler.handlerAdded(*ctx_);

  BatchingFrameHandler::FlushList flushList;
  handler.setFlushList(&flushList);
  (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
  ASSERT_FALSE(flushList.empty());

  handler.handlerRemoved(*ctx_);

  EXPECT_TRUE(flushList.empty());
  EXPECT_FALSE(handler.isScheduled());
  EXPECT_EQ(drainFlushList(flushList), 0);
}

// A batcher destroyed while enqueued unlinks itself, leaving the caller's list
// safe to drain.
TEST_F(BatchingFrameHandlerTest, FlushListUnlinksOnHandlerTeardown) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  BatchingFrameHandler::FlushList flushList;

  {
    BatchingFrameHandler handler(config);
    handler.handlerAdded(*ctx_);
    handler.setFlushList(&flushList);
    (void)handler.onWrite(*ctx_, wrapFrame(makePayload(100)));
    EXPECT_FALSE(flushList.empty());
  }

  EXPECT_TRUE(flushList.empty());
}

} // namespace
} // namespace apache::thrift::fast_thrift::frame::write::handler

// ============================================================================
// Pipeline Integration Tests
// ============================================================================
//
// These tests exercise backpressure through a static pipeline, verifying
// the write-ready registration and dispatch chain end-to-end. The unit tests
// above call onWriteReady() directly and bypass the pipeline.

namespace apache::thrift::fast_thrift::frame::write::handler {

namespace cp = apache::thrift::fast_thrift::channel_pipeline;
using cp::test::StaticMockHeadHandler;
using cp::test::StaticMockTailHandler;
using cp::test::TestAllocator;

HANDLER_TAG(batching);

class BatchingFrameHandlerPipelineTest : public ::testing::Test {
 protected:
  void SetUp() override {
    transport_.reset();
    app_.reset();
    allocator_.reset();
    handlerPtr_ = nullptr;
  }

  auto buildPipeline(BatchingHandlerConfig config = {}) {
    auto pipeline =
        cp::StaticPipelineBuilder<
            StaticMockHeadHandler,
            StaticMockTailHandler,
            TestAllocator>(cp::EvbExecutionDomain{evb_})
            .setHead(&transport_)
            .setTail(&app_)
            .setAllocator(&allocator_)
            .addNextOutbound<BatchingFrameHandler>(batching_tag, config)
            .build();
    handlerPtr_ = &pipeline->handler(batching_tag);
    return pipeline;
  }

  static cp::TypeErasedBox wrapFrame(std::unique_ptr<folly::IOBuf> buf) {
    return cp::TypeErasedBox(std::move(buf));
  }

  static std::unique_ptr<folly::IOBuf> makePayload(size_t size) {
    auto buf = folly::IOBuf::create(size);
    buf->append(size);
    return buf;
  }

  enum class Teardown { Close, Deactivate };

  // Runs the loop flush of one frame. The transport closes or deactivates the
  // pipeline inside that write and then returns `writeResult`. Returns the
  // transport writes, whether a write-ready wait is pending, and the
  // exceptions that reached the tail.
  std::tuple<int, bool, int> flushWhoseWriteStopsThePipeline(
      Teardown teardown, cp::Result writeResult) {
    auto pipeline = buildPipeline();
    pipeline->activate();
    transport_.setWriteCallback([&](std::unique_ptr<folly::IOBuf>) {
      if (teardown == Teardown::Close) {
        pipeline->close();
      } else {
        pipeline->deactivate();
      }
      return writeResult;
    });
    (void)pipeline->fireWrite(wrapFrame(makePayload(100)));
    evb_.loopOnce(EVLOOP_NONBLOCK);
    transport_.setWriteCallback(nullptr);

    return std::tuple(
        transport_.writeCount(),
        pipeline->hasPendingWriteReady(),
        app_.exceptionCount());
  }

  folly::EventBase evb_;
  StaticMockHeadHandler transport_;
  StaticMockTailHandler app_;
  TestAllocator allocator_;
  BatchingFrameHandler* handlerPtr_{nullptr};
};

// The pipeline records the handler as waiting when it calls
// ctx.awaitWriteReady() after backpressure.
TEST_F(BatchingFrameHandlerPipelineTest, AwaitsWriteReadyOnBackpressure) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 100,
      .maxPendingFrames = 10,
  };
  transport_.setWriteResult(cp::Result::Backpressure);
  auto pipeline = buildPipeline(config);

  (void)pipeline->fireWrite(wrapFrame(makePayload(60)));
  (void)pipeline->fireWrite(wrapFrame(makePayload(60)));

  EXPECT_TRUE(pipeline->hasPendingWriteReady());
  EXPECT_TRUE(handlerPtr_->isBackpressured());
}

// Verifies that pipeline->onWriteReady() reaches
// BatchingFrameHandler::onWriteReady(), which clears backpressure and flushes
// the data buffered during backpressure.
TEST_F(BatchingFrameHandlerPipelineTest, WriteReadyDispatchedThroughPipeline) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 100,
      .maxPendingFrames = 10,
  };
  transport_.setWriteResult(cp::Result::Backpressure);
  auto pipeline = buildPipeline(config);

  // Trigger threshold flush → backpressure
  (void)pipeline->fireWrite(wrapFrame(makePayload(60)));
  (void)pipeline->fireWrite(wrapFrame(makePayload(60)));
  EXPECT_TRUE(pipeline->hasPendingWriteReady());

  // Buffer a frame during backpressure
  (void)pipeline->fireWrite(wrapFrame(makePayload(30)));
  EXPECT_TRUE(handlerPtr_->hasPendingData());

  // Simulate transport becoming writable
  transport_.setWriteResult(cp::Result::Success);
  pipeline->onWriteReady();

  EXPECT_FALSE(pipeline->hasPendingWriteReady());
  EXPECT_FALSE(handlerPtr_->isBackpressured());
  EXPECT_FALSE(handlerPtr_->hasPendingData());
  EXPECT_EQ(transport_.writeCount(), 2);
}

// Deferred flushes can discover pressure after onWrite returned. Subsequent
// writes report that pressure while their own flush remains scheduled.
TEST_F(BatchingFrameHandlerPipelineTest, LoopTickBackpressureRegisters) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  transport_.setWriteResult(cp::Result::Backpressure);
  auto pipeline = buildPipeline(config);

  // Write below threshold — loop callback scheduled, no flush yet
  (void)pipeline->fireWrite(wrapFrame(makePayload(100)));
  EXPECT_FALSE(pipeline->hasPendingWriteReady());
  EXPECT_FALSE(handlerPtr_->isBackpressured());

  // Loop tick fires doFlush() → encounters backpressure → waits for write-ready
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_TRUE(pipeline->hasPendingWriteReady());
  EXPECT_TRUE(handlerPtr_->isBackpressured());
  EXPECT_FALSE(handlerPtr_->isScheduled());

  // Accepted writes keep their normal loop flush while reporting pressure.
  EXPECT_EQ(
      pipeline->fireWrite(wrapFrame(makePayload(50))),
      cp::Result::Backpressure);
  EXPECT_TRUE(handlerPtr_->hasPendingData());
  EXPECT_TRUE(handlerPtr_->isScheduled());
  evb_.loopOnce(EVLOOP_NONBLOCK);
  EXPECT_FALSE(handlerPtr_->hasPendingData());
  EXPECT_EQ(transport_.writeCount(), 2);

  // Readiness clears the pressure signal without retransmitting the batch.
  transport_.setWriteResult(cp::Result::Success);
  pipeline->onWriteReady();

  EXPECT_FALSE(handlerPtr_->hasPendingData());
  EXPECT_FALSE(handlerPtr_->isBackpressured());
  EXPECT_EQ(transport_.writeCount(), 2);
}

// Verifies that when the transport returns Result::Error, the exception fired
// by BatchingFrameHandler propagates through the pipeline and reaches the tail.
TEST_F(BatchingFrameHandlerPipelineTest, TransportErrorPropagatesToTail) {
  BatchingHandlerConfig config{
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 32,
  };
  transport_.setWriteResult(cp::Result::Error);
  auto pipeline = buildPipeline(config);

  // Write below threshold — flush happens on loop tick, where the transport
  // error is observed and converted to an exception.
  (void)pipeline->fireWrite(wrapFrame(makePayload(100)));
  EXPECT_EQ(app_.exceptionCount(), 0);

  evb_.loopOnce(EVLOOP_NONBLOCK);

  EXPECT_EQ(app_.exceptionCount(), 1);
}

TEST_F(
    BatchingFrameHandlerPipelineTest,
    ADeactivateInABackpressuredFlushWriteLeavesNoWait) {
  EXPECT_THAT(
      flushWhoseWriteStopsThePipeline(
          Teardown::Deactivate, cp::Result::Backpressure),
      Eq(std::tuple(1, false, 0)));
}

// The close removes the handler, so the failed write reaches no handler.
TEST_F(
    BatchingFrameHandlerPipelineTest,
    ACloseInAFailedFlushWriteFiresNoException) {
  EXPECT_THAT(
      flushWhoseWriteStopsThePipeline(Teardown::Close, cp::Result::Error),
      Eq(std::tuple(1, false, 0)));
}

// After a deactivate the handler stays in the pipeline, so the tail hears of
// the failed write.
TEST_F(
    BatchingFrameHandlerPipelineTest,
    ADeactivateInAFailedFlushWriteFiresTheException) {
  EXPECT_THAT(
      flushWhoseWriteStopsThePipeline(Teardown::Deactivate, cp::Result::Error),
      Eq(std::tuple(1, false, 1)));
}

// ============================================================================
// Tracker mixin: verify the hooks (onWrite, onFlush, onWriteComplete) fire
// when the batcher is instantiated with a non-NoOp tracker.
// ============================================================================

namespace {

struct CapturingEvent : channel_pipeline::EventTag<int> {};

struct CapturingTracker {
  using PublishedEvents = channel_pipeline::Events<>;
  using SubscribedEvents = channel_pipeline::Events<CapturingEvent>;
  using FlushWritesEventType = void;

  size_t onWriteCount{0};
  size_t onFlushCount{0};
  size_t onDiscardCount{0};
  size_t eventCount{0};

  void onWrite() noexcept { ++onWriteCount; }
  void onFlush() noexcept { ++onFlushCount; }
  void onDiscard() noexcept { ++onDiscardCount; }

  template <channel_pipeline::PipelineEvent E, typename Context>
    requires std::same_as<E, CapturingEvent>
  void on(Context&, const int&) noexcept {
    ++eventCount;
  }
};

static_assert(WriteCompletionTracker<CapturingTracker>);

struct FlushWritesEvent : channel_pipeline::EventTag<> {};

class BatchingFrameHandlerTrackerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    evb_ = std::make_unique<folly::EventBase>();
    ctx_ = std::make_unique<MockContext>(evb_.get());
  }

  std::unique_ptr<folly::EventBase> evb_;
  std::unique_ptr<MockContext> ctx_;
};

} // namespace

TEST_F(BatchingFrameHandlerTrackerTest, TrackerHooksFireOnWriteAndFlush) {
  BatchingFrameHandlerT<CapturingTracker> handler({
      .maxPendingBytes = 64 * 1024,
      .maxPendingFrames = 3,
  });
  handler.handlerAdded(*ctx_);

  // Three writes — third one triggers a flush at the frame threshold.
  ASSERT_EQ(
      handler.onWrite(*ctx_, wrapFrame(makePayload(64))),
      apache::thrift::fast_thrift::channel_pipeline::Result::Success);
  ASSERT_EQ(
      handler.onWrite(*ctx_, wrapFrame(makePayload(64))),
      apache::thrift::fast_thrift::channel_pipeline::Result::Success);
  ASSERT_EQ(
      handler.onWrite(*ctx_, wrapFrame(makePayload(64))),
      apache::thrift::fast_thrift::channel_pipeline::Result::Success);

  EXPECT_EQ(handler.tracker().onWriteCount, 3u);
  EXPECT_EQ(handler.tracker().onFlushCount, 1u);
}

// A teardown is imminent and the batch is still buffered: FlushWrites has to
// push it downstream there and then, or the frame dies with the connection.
TEST_F(BatchingFrameHandlerTrackerTest, FlushWritesEventFlushesPendingBatch) {
  BatchingFrameHandlerT<NoOpWriteCompletionTracker, FlushWritesEvent> handler;
  handler.handlerAdded(*ctx_);

  ASSERT_EQ(
      handler.onWrite(*ctx_, wrapFrame(makePayload(64))),
      apache::thrift::fast_thrift::channel_pipeline::Result::Success);
  ASSERT_TRUE(handler.hasPendingData());
  ASSERT_TRUE(ctx_->writtenBatches().empty()) << "batched, not yet downstream";

  handler.on<FlushWritesEvent>(*ctx_);

  EXPECT_FALSE(handler.hasPendingData());
  EXPECT_EQ(ctx_->writtenBatches().size(), 1u)
      << "batch never reached the next handler";
}

// Nothing buffered is not an error, and must not manufacture an empty write.
TEST_F(BatchingFrameHandlerTrackerTest, FlushWritesEventOnEmptyBatchIsNoOp) {
  BatchingFrameHandlerT<NoOpWriteCompletionTracker, FlushWritesEvent> handler;
  handler.handlerAdded(*ctx_);

  handler.on<FlushWritesEvent>(*ctx_);

  EXPECT_TRUE(ctx_->writtenBatches().empty());
}

// Going inactive throws the buffered batch away instead of flushing it. The
// tracker has to hear about that, or it keeps counting frames that will never
// reach the socket.
TEST_F(BatchingFrameHandlerTrackerTest, DiscardedBatchNotifiesTracker) {
  BatchingFrameHandlerT<CapturingTracker> handler;
  handler.handlerAdded(*ctx_);

  ASSERT_EQ(
      handler.onWrite(*ctx_, wrapFrame(makePayload(64))),
      apache::thrift::fast_thrift::channel_pipeline::Result::Success);
  handler.onPipelineInactive(*ctx_);

  EXPECT_EQ(handler.tracker().onFlushCount, 0u);
  EXPECT_EQ(handler.tracker().onDiscardCount, 1u);
}

TEST_F(BatchingFrameHandlerTrackerTest, TypedEventDelegatesToTracker) {
  BatchingFrameHandlerT<CapturingTracker> handler;
  handler.handlerAdded(*ctx_);

  // The batcher should pass the payload through to the tracker
  // unchanged. The tracker owns the typed event subscription.
  // We pass a dummy int box twice and confirm the tracker received both.
  handler.on<CapturingEvent>(*ctx_, 0);
  handler.on<CapturingEvent>(*ctx_, 0);

  EXPECT_EQ(handler.tracker().eventCount, 2u);
}

} // namespace apache::thrift::fast_thrift::frame::write::handler
