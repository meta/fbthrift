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

#include <folly/portability/GTest.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/ExecutionDomain.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/HandlerTag.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticContextHandle.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/StaticPipelineBuilder.h>
#include <thrift/lib/cpp2/fast_thrift/channel_pipeline/test/StaticPipelineTestHandlers.h>

#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace apache::thrift::fast_thrift::channel_pipeline::test {
namespace {

HANDLER_TAG(reply_origin);

class ReplyOrigin {
 public:
  explicit ReplyOrigin(std::optional<StaticContextHandle>* reply)
      : reply_(reply) {}

  Result onRead(auto& ctx, TypeErasedBox&&) noexcept {
    reply_->emplace(ctx);
    return Result::Success;
  }
  void handlerAdded(auto&) noexcept {}
  void handlerRemoved(auto&) noexcept {}
  void onPipelineActive(auto&) noexcept {}
  void onPipelineInactive(auto&) noexcept {}
  void onReadReady(auto&) noexcept {}
  void onException(auto&, folly::exception_wrapper&&) noexcept {}
  void onWriteReady(auto&) noexcept {}

  Result onWrite(auto&, TypeErasedBox&&) noexcept {
    ADD_FAILURE() << "A reply must begin upstream of its origin";
    return Result::Error;
  }

 private:
  std::optional<StaticContextHandle>* reply_;
};

TEST(StaticContextHandleTest, ResumesAnOrdinaryHandlerContext) {
  InlineExecution domain;
  std::optional<StaticContextHandle> reply;
  SimpleBufferAllocator allocator;
  StaticHeadHandler head;
  auto pipeline = StaticPipelineBuilder<StaticHeadHandler, NoPipelineEndpoint>::
                      forExecutionDomain(domain)
                          .setHead(&head)
                          .setAllocator(&allocator)
                          .addNextDuplex<ReplyOrigin>(reply_origin_tag, &reply)
                          .build();
  domain.post([&] {
    pipeline->activate();
    ASSERT_EQ(pipeline->fireRead(erase_and_box(0)), Result::Success);
    ASSERT_TRUE(reply.has_value());
    auto& handle = *reply;
    EXPECT_EQ(std::move(handle).fireWrite(erase_and_box(7)), Result::Success);
    // A consumed handle is empty; a second write must return an error.
    // NOLINTNEXTLINE(bugprone-use-after-move)
    EXPECT_EQ(std::move(handle).fireWrite(erase_and_box(1)), Result::Error);

    ASSERT_EQ(pipeline->fireRead(erase_and_box(0)), Result::Success);
    pipeline->deactivate();
    EXPECT_EQ(std::move(*reply).fireWrite(erase_and_box(8)), Result::Success);

    ASSERT_EQ(pipeline->fireRead(erase_and_box(0)), Result::Success);
    EXPECT_EQ(std::move(*reply).fireWrite(erase_and_box(1)), Result::Error);

    pipeline->activate();
    ASSERT_EQ(pipeline->fireRead(erase_and_box(0)), Result::Success);
    pipeline.reset();
    EXPECT_EQ(std::move(*reply).fireWrite(erase_and_box(1)), Result::Error);
  });
  EXPECT_EQ(head.writeCount(), 2);
}

class ReplyTail : public StaticTailHandler {
 public:
  explicit ReplyTail(std::optional<StaticContextHandle>& reply)
      : reply_(reply) {}

  Result onRead(auto& ctx, TypeErasedBox&&) noexcept {
    reply_.emplace(ctx);
    return Result::Success;
  }

 private:
  std::optional<StaticContextHandle>& reply_;
};

TEST(StaticContextHandleTest, ResumesATailEndpointContext) {
  InlineExecution domain;
  std::optional<StaticContextHandle> reply;
  std::vector<std::string> trace;
  SimpleBufferAllocator allocator;
  StaticHeadHandler head;
  ReplyTail tail(reply);
  auto pipeline =
      StaticPipelineBuilder<StaticHeadHandler, ReplyTail>::forExecutionDomain(
          domain)
          .setHead(&head)
          .setTail(&tail)
          .setAllocator(&allocator)
          .addNextDuplex<TraceHandler>(reply_origin_tag, &trace, "handler")
          .build();
  domain.post([&] {
    pipeline->activate();
    trace.clear();
    ASSERT_EQ(pipeline->fireRead(erase_and_box(0)), Result::Success);
    ASSERT_TRUE(reply);
    EXPECT_EQ(std::move(*reply).fireWrite(erase_and_box(7)), Result::Success);
    ASSERT_EQ(pipeline->fireRead(erase_and_box(0)), Result::Success);
    pipeline->close();
    EXPECT_EQ(std::move(*reply).fireWrite(erase_and_box(1)), Result::Error);
  });
  EXPECT_EQ(
      trace,
      (std::vector<std::string>{
          "handler.read",
          "handler.write",
          "handler.read",
          "handler.inactive",
          "handler.removed"}));
  EXPECT_EQ(head.writeCount(), 1);
}

} // namespace
} // namespace apache::thrift::fast_thrift::channel_pipeline::test
