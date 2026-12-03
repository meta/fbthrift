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
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/PipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/MockAdapters.h>

#include <folly/io/async/EventBase.h>
#include <folly/portability/GTest.h>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

// Small inline-eligible seam message.
struct Ping {
  int value{0};
};

// A tail endpoint that propagates inbound past itself via ctx.fireRead.
class ForwardingTail {
 public:
  Result onRead(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    ++onReadCount_;
    return ctx.fireRead(std::move(msg));
  }
  void onException(folly::exception_wrapper&&) noexcept {}
  void onWriteReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  int onReadCount() const { return onReadCount_; }

 private:
  int onReadCount_{0};
};

// The outbound mirror: a head endpoint that propagates past itself via
// ctx.fireWrite.
class ForwardingHead {
 public:
  Result onWrite(detail::ContextImpl& ctx, TypeErasedBox&& msg) noexcept {
    ++onWriteCount_;
    return ctx.fireWrite(std::move(msg));
  }
  void onReadReady() noexcept {}
  void handlerAdded() noexcept {}
  void handlerRemoved() noexcept {}
  void onPipelineActive() noexcept {}
  void onPipelineInactive() noexcept {}

  int onWriteCount() const { return onWriteCount_; }

 private:
  int onWriteCount_{0};
};

} // namespace

// A pipeline whose tail propagates past itself with nothing bound has no
// downstream, so the past-tail read reports an error.
TEST(PipelineBindTest, UnboundTailForwardReturnsError) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  MockHeadHandler head;
  ForwardingTail tail;
  auto source = PipelineBuilder<MockHeadHandler, ForwardingTail>()
                    .setExecutionDomain(EvbExecutionDomain(evb))
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();

  EXPECT_EQ(source->fireRead(erase_and_box(Ping{1})), Result::Error);
  EXPECT_EQ(tail.onReadCount(), 1); // the tail still ran
}

// Outbound mirror of UnboundTailForwardReturnsError: a head that propagates
// past itself with nothing bound has no downstream, so the past-head write
// errors.
TEST(PipelineBindTest, UnboundHeadForwardReturnsError) {
  folly::EventBase evb;
  SimpleBufferAllocator allocator;
  ForwardingHead head;
  MockTailHandler tail;
  auto source = PipelineBuilder<ForwardingHead, MockTailHandler>()
                    .setExecutionDomain(EvbExecutionDomain(evb))
                    .setHead(&head)
                    .setTail(&tail)
                    .setAllocator(&allocator)
                    .build();

  EXPECT_EQ(source->fireWrite(erase_and_box(Ping{1})), Result::Error);
  EXPECT_EQ(head.onWriteCount(), 1); // the head still ran
}

} // namespace apache::thrift::fast_thrift::channel_pipeline::test
