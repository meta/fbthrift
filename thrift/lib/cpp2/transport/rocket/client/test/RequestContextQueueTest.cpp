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

#include <memory>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/transport/rocket/client/RequestContextQueue.h>

using namespace apache::thrift;
using namespace apache::thrift::rocket;

namespace {

class NoopTimeout : public folly::HHWheelTimer::Callback {
 public:
  void timeoutExpired() noexcept override {}
};

class RequestContextQueueTest : public testing::Test {
 protected:
  ~RequestContextQueueTest() override {
    for (auto& ctx : contexts_) {
      if (ctx->state() != RequestContext::State::COMPLETE) {
        queue_.markAsResponded(*ctx);
      }
    }
  }

  // Takes a request through scheduling and a completed socket write, leaving
  // it waiting for a response.
  RequestContext& send(
      uint32_t streamId, FrameType frameType = FrameType::REQUEST_RESPONSE) {
    auto& ctx = *contexts_.emplace_back(
        std::make_unique<RequestContext>(
            [frameType](int32_t) {
              return std::pair<std::unique_ptr<folly::IOBuf>, FrameType>(
                  nullptr, frameType);
            },
            /* serverVersion */ 10,
            StreamId(streamId),
            queue_));
    ctx.setTimeoutInfo(
        evb_.timer(), timeout_, std::chrono::milliseconds::zero());
    queue_.enqueueScheduledWrite(ctx);
    queue_.prepareNextScheduledWritesBatch([](RequestContext&) {});
    queue_.markNextSendingBatchAsSent([](RequestContext&) {});
    return ctx;
  }

  RequestContext* find(uint32_t streamId) {
    return queue_.getRequestResponseContext(StreamId(streamId));
  }

  folly::EventBase evb_;
  NoopTimeout timeout_;
  RequestContextQueue queue_;
  std::vector<std::unique_ptr<RequestContext>> contexts_;
};

TEST_F(RequestContextQueueTest, FindsInFlightRequestsAcrossGrowth) {
  constexpr uint32_t kInFlight = 1000;
  std::vector<RequestContext*> sent;
  for (uint32_t i = 0; i < kInFlight; ++i) {
    sent.push_back(&send(2 * i + 1));
  }

  for (uint32_t i = 0; i < kInFlight; i += 2) {
    queue_.markAsResponded(*sent[i]);
  }

  for (uint32_t i = 0; i < kInFlight; ++i) {
    EXPECT_EQ(find(2 * i + 1), i % 2 == 0 ? nullptr : sent[i]);
  }
}

TEST_F(RequestContextQueueTest, StreamIdsInOneBucket) {
  // Stream ids 512 apart share a bucket at every table size up to 256.
  auto& first = send(1);
  auto& middle = send(513);
  auto& last = send(1025);

  queue_.markAsResponded(middle);

  EXPECT_EQ(find(1), &first);
  EXPECT_EQ(find(513), nullptr);
  EXPECT_EQ(find(1025), &last);
}

} // namespace
